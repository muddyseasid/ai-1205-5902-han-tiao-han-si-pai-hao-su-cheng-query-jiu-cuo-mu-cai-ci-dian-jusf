"""Public service facade for M6 weld_dict_rollout."""

from __future__ import annotations

import contextlib
from contextlib import contextmanager
from typing import Any, Callable, Iterator

from welding_rod_query.core import WeldSqliteStore, load_project_json
from welding_rod_query.filler_alias_graph import FillerAliasGraphService
from welding_rod_query.toughness_floor_gate import ToughnessFloorGateService
from welding_rod_query.weld_audit_ledger import WeldAuditLedgerService

from .canary_store import (
    _DEFAULT_BREAKER,
    _DEFAULT_SALT,
    apply_revision_transition,
    dictionary_config_hash,
    ensure_baseline_revision,
    fetch_baseline_policy_row,
    fetch_revision_history,
    write_rollout_snapshot,
)
from .contracts import (
    SPLIT_GROUP_CANARY,
    CircuitBreakerEvaluation,
    RolloutRevisionRecord,
    RolloutState,
    RolloutTransitionResult,
    SplitRoutingDecision,
    VersionGroupMetrics,
    VersionProfile,
)
from .split_router import DEFAULT_BUCKET_SPACE, resolve_routing_key, route_query

_TARGET_MODULES = ("filler_alias_graph", "toughness_floor_gate", "weld_audit_ledger")


class WeldDictRolloutService:
    """Manages concurrent dual-dictionary serving, stable split routing, and circuit breaking.

    Unlike a global cut-over, both dictionary versions stay compiled and live.
    Each query is deterministically routed to baseline or canary by a stable
    identity hash, then bound to that one version across rewrite, toughness
    gate, and audit. When canary-group ratios exceed configured limits the
    breaker atomically moves 100% of subsequent traffic back to baseline.
    """

    def __init__(
        self,
        store: WeldSqliteStore | None = None,
        alias_service: FillerAliasGraphService | None = None,
        toughness_service: ToughnessFloorGateService | None = None,
        ledger_service: WeldAuditLedgerService | None = None,
    ) -> None:
        self.store = store or WeldSqliteStore()
        policies: dict[str, Any] = load_project_json("configs/welding_policies.json")
        self._baseline_policy: dict[str, Any] = dict(policies.get("baseline_policy", {}))
        self._canary_presets: dict[str, Any] = dict(policies.get("canary_presets", {}))
        routing_cfg = dict(policies.get("split_routing", {}))
        self._routing_salt = str(routing_cfg.get("salt", _DEFAULT_SALT))
        self._bucket_space = int(routing_cfg.get("fallback_bucket_space", DEFAULT_BUCKET_SPACE))
        breaker_cfg = dict(_DEFAULT_BREAKER)
        breaker_cfg.update(policies.get("circuit_breaker", {}))
        self._breaker_config = breaker_cfg

        self.alias_service = alias_service
        self.toughness_service = toughness_service
        self.ledger_service = ledger_service
        self._extra_listeners: list[Callable[[str, str], dict[str, object]]] = []

        self._active_state = ensure_baseline_revision(
            self.store,
            self._baseline_policy,
            routing_salt=self._routing_salt,
            circuit_breaker_config=self._breaker_config,
        )
        self._sync_registries(self._active_state)
        self._bind_default_baseline(self._active_state)

    def register_listener(self, callback: Callable[[str, str], dict[str, object]]) -> None:
        """Attach an additional cache-invalidation hook receiving (config_hash, version_tag)."""
        self._extra_listeners.append(callback)

    @property
    def active_state(self) -> RolloutState:
        """Return currently active rollout state."""
        return self._active_state

    @property
    def routing_salt(self) -> str:
        """Return the salt used by the stable split router."""
        return self._active_state.routing_salt or self._routing_salt

    @property
    def circuit_breaker_config(self) -> dict[str, Any]:
        """Return configured circuit breaker thresholds."""
        return dict(self._active_state.circuit_breaker_config or self._breaker_config)

    def refresh_state(self) -> RolloutState:
        """Reload current state from SQLite WAL store."""
        self._active_state = ensure_baseline_revision(
            self.store,
            self._baseline_policy,
            routing_salt=self._routing_salt,
            circuit_breaker_config=self._breaker_config,
        )
        self._sync_registries(self._active_state)
        self._bind_default_baseline(self._active_state)
        return self._active_state

    def _sync_registries(self, state: RolloutState) -> None:
        """Compile both dictionary versions into M3/M4 registries without a global cut-over."""
        if state.baseline is not None and self.alias_service is not None:
            self.alias_service.register_version(
                config_hash=state.baseline.config_hash,
                version_tag=state.baseline.version_tag,
                extra_aliases=state.baseline.policy_payload.get("extra_aliases", []),
            )
        if state.canary is not None and self.alias_service is not None:
            self.alias_service.register_version(
                config_hash=state.canary.config_hash,
                version_tag=state.canary.version_tag,
                extra_aliases=state.canary.policy_payload.get("extra_aliases", []),
            )
        if state.baseline is not None and self.toughness_service is not None:
            self.toughness_service.register_version(
                config_hash=state.baseline.config_hash,
                version_tag=state.baseline.version_tag,
                policy_payload=state.baseline.policy_payload,
            )
        if state.canary is not None and self.toughness_service is not None:
            self.toughness_service.register_version(
                config_hash=state.canary.config_hash,
                version_tag=state.canary.version_tag,
                policy_payload=state.canary.policy_payload,
            )

    def _bind_default_baseline(self, state: RolloutState) -> None:
        """Pin module default bindings and ledger summary to the baseline version."""
        baseline = state.baseline
        if baseline is None:
            return
        if self.alias_service is not None:
            self.alias_service.invalidate_on_config_change(
                new_config_hash=baseline.config_hash,
                version_tag=baseline.version_tag,
                extra_aliases=baseline.policy_payload.get("extra_aliases", []),
            )
        if self.toughness_service is not None:
            self.toughness_service.invalidate_on_config_change(
                new_config_hash=baseline.config_hash,
                version_tag=baseline.version_tag,
                policy_payload=baseline.policy_payload,
            )
        if self.ledger_service is not None:
            self.ledger_service.invalidate_on_config_change(
                new_config_hash=baseline.config_hash,
                version_tag=baseline.version_tag,
            )
        return None

    @contextmanager
    def bind_routed_version(self, decision: SplitRoutingDecision) -> Iterator[None]:
        """Bind M3/M4 to the routed dictionary version for the duration of one query."""
        config_hash = decision.config_hash
        with contextlib.ExitStack() as stack:
            if self.alias_service is not None:
                stack.enter_context(self.alias_service.bind_version(config_hash))
            if self.toughness_service is not None:
                stack.enter_context(self.toughness_service.bind_version(config_hash))
            yield

    def route(
        self,
        raw_query: str,
        routing_key: str | None = None,
        trace_id: str | None = None,
    ) -> SplitRoutingDecision:
        """Deterministically assign a query to baseline or canary for this rollout state."""
        state = self._active_state
        if state.baseline is None:
            raise RuntimeError("Rollout baseline version is not initialized")
        key = resolve_routing_key(routing_key, raw_query, trace_id)
        split_group, profile, bucket = route_query(
            routing_key=key,
            canary_percent=state.canary_percent,
            baseline=state.baseline,
            canary=state.canary,
            salt=state.routing_salt or self._routing_salt,
            bucket_space=self._bucket_space,
        )
        return SplitRoutingDecision(
            routing_key=key,
            bucket=bucket,
            bucket_space=self._bucket_space,
            split_group=split_group,
            version_tag=profile.version_tag,
            config_hash=profile.config_hash,
            canary_percent=state.canary_percent,
        )

    def publish_canary(
        self,
        expected_revision: int,
        version_tag: str = "dict-v2026.12.05-arctic",
        canary_percent: int = 25,
        policy_overrides: dict[str, Any] | None = None,
        operator: str = "welding_admin",
        reason: str = "canary rollout publish",
    ) -> RolloutTransitionResult:
        """Publish a canary dictionary that serves concurrently with the baseline."""
        merged = dict(self._baseline_policy)
        preset = self._canary_presets.get(version_tag)
        if isinstance(preset, dict):
            merged.update(preset)
        if policy_overrides:
            merged.update(policy_overrides)
        merged["version_tag"] = version_tag
        merged["canary_percent"] = canary_percent

        state = self._active_state
        if state.baseline is None:
            raise RuntimeError("Rollout baseline version is not initialized")
        canary_hash = dictionary_config_hash(merged)
        canary_profile = VersionProfile(
            version_tag=version_tag,
            config_hash=canary_hash,
            canary_percent=canary_percent,
            status="CANARY_ACTIVE" if canary_percent < 100 else "FULL_ACTIVE",
            policy_payload=merged,
        )
        status = (
            "CANARY_PUBLISHED_ZERO_TRAFFIC"
            if canary_percent == 0
            else ("CANARY_ACTIVE" if canary_percent < 100 else "FULL_ACTIVE")
        )

        new_state, parent_rev = apply_revision_transition(
            store=self.store,
            expected_revision=expected_revision,
            action="PUBLISH_CANARY",
            baseline_profile=state.baseline,
            canary_profile=canary_profile,
            status=status,
            operator=operator,
            reason=reason,
            target_modules=_TARGET_MODULES,
            routing_salt=state.routing_salt or self._routing_salt,
            circuit_breaker_config=state.circuit_breaker_config or self._breaker_config,
        )
        self._active_state = new_state
        write_rollout_snapshot(self.store, new_state)
        self._sync_registries(new_state)
        invalidated = self._post_transition_invalidation(new_state)
        return RolloutTransitionResult(
            state=new_state,
            action="PUBLISH_CANARY",
            parent_revision=parent_rev,
            invalidated_modules=invalidated,
        )

    def revert_canary(
        self,
        expected_revision: int,
        operator: str = "welding_admin",
        reason: str = "manual canary rollback",
    ) -> RolloutTransitionResult:
        """Remove the canary and serve baseline to 100% of queries."""
        baseline_profile = self._baseline_profile()
        new_state, parent_rev = apply_revision_transition(
            store=self.store,
            expected_revision=expected_revision,
            action="REVERT_CANARY",
            baseline_profile=baseline_profile,
            canary_profile=None,
            status="REVERTED_TO_BASELINE",
            operator=operator,
            reason=reason,
            target_modules=_TARGET_MODULES,
            routing_salt=self._active_state.routing_salt or self._routing_salt,
            circuit_breaker_config=self._active_state.circuit_breaker_config
            or self._breaker_config,
        )
        self._active_state = new_state
        write_rollout_snapshot(self.store, new_state)
        invalidated = self._post_transition_invalidation(new_state)
        return RolloutTransitionResult(
            state=new_state,
            action="REVERT_CANARY",
            parent_revision=parent_rev,
            invalidated_modules=invalidated,
        )

    def trip_circuit_breaker(
        self,
        expected_revision: int,
        reason: str = "high block rate circuit break",
    ) -> RolloutTransitionResult:
        """One-shot switch: keep the canary compiled but route all traffic to baseline."""
        state = self._active_state
        baseline_profile = self._baseline_profile()
        broken_canary = None
        if state.canary is not None:
            broken_canary = VersionProfile(
                version_tag=state.canary.version_tag,
                config_hash=state.canary.config_hash,
                canary_percent=0,
                status="CIRCUIT_BROKEN",
                policy_payload=dict(state.canary.policy_payload),
            )
        new_state, parent_rev = apply_revision_transition(
            store=self.store,
            expected_revision=expected_revision,
            action="CIRCUIT_BREAK",
            baseline_profile=baseline_profile,
            canary_profile=broken_canary,
            status="CIRCUIT_BROKEN_BASELINE",
            operator="circuit_breaker",
            reason=reason,
            target_modules=_TARGET_MODULES,
            routing_salt=state.routing_salt or self._routing_salt,
            circuit_breaker_config=state.circuit_breaker_config or self._breaker_config,
        )
        self._active_state = new_state
        write_rollout_snapshot(self.store, new_state)
        self._sync_registries(new_state)
        invalidated = self._post_transition_invalidation(new_state)
        return RolloutTransitionResult(
            state=new_state,
            action="CIRCUIT_BREAK",
            parent_revision=parent_rev,
            invalidated_modules=invalidated,
        )

    def evaluate_circuit_breaker(self) -> CircuitBreakerEvaluation:
        """Trip automatically when a canary group ratio crosses its configured limit."""
        state = self._active_state
        thresholds = dict(state.circuit_breaker_config or self._breaker_config)
        if state.canary is None or state.canary_percent <= 0:
            return CircuitBreakerEvaluation(
                tripped=False,
                reason="no active canary traffic",
                canary_metrics=None,
                thresholds=thresholds,
            )

        canary_metrics = self._metrics_for_canary()
        if canary_metrics is None:
            return CircuitBreakerEvaluation(
                tripped=False,
                reason="no canary audit samples yet",
                canary_metrics=None,
                thresholds=thresholds,
            )

        min_samples = int(thresholds.get("min_canary_samples", 1))
        if canary_metrics.total_queries < min_samples:
            return CircuitBreakerEvaluation(
                tripped=False,
                reason=f"insufficient canary samples: {canary_metrics.total_queries} < {min_samples}",
                canary_metrics=canary_metrics,
                thresholds=thresholds,
            )

        max_block = float(thresholds.get("max_block_rate", 1.0))
        max_no_available = float(thresholds.get("max_no_available_rate", 1.0))
        if canary_metrics.block_rate > max_block:
            reason = (
                f"canary block_rate {canary_metrics.block_rate:.4f} exceeds limit {max_block:.4f}"
            )
        elif canary_metrics.no_available_rate > max_no_available:
            reason = (
                "canary no_available_rate "
                f"{canary_metrics.no_available_rate:.4f} exceeds limit {max_no_available:.4f}"
            )
        else:
            return CircuitBreakerEvaluation(
                tripped=False,
                reason="ratios within limits",
                canary_metrics=canary_metrics,
                thresholds=thresholds,
            )

        transition = self.trip_circuit_breaker(expected_revision=state.revision, reason=reason)
        return CircuitBreakerEvaluation(
            tripped=True,
            reason=reason,
            canary_metrics=canary_metrics,
            thresholds=thresholds,
            transition=transition,
        )

    def version_group_metrics(self) -> list[VersionGroupMetrics]:
        """Return audit ratios grouped by dictionary version and split group."""
        if self.ledger_service is None:
            return []
        return self.ledger_service.get_version_group_metrics()

    def _metrics_for_canary(self) -> VersionGroupMetrics | None:
        if self.ledger_service is None or self._active_state.canary is None:
            return None
        canary_hash = self._active_state.canary.config_hash
        for metric in self.ledger_service.get_version_group_metrics():
            if (
                metric.config_hash == canary_hash
                and metric.split_group == SPLIT_GROUP_CANARY
            ):
                return metric
        return None

    def _baseline_profile(self) -> VersionProfile:
        state = self._active_state
        if state.baseline is not None:
            return state.baseline
        baseline = fetch_baseline_policy_row(self.store) or dict(self._baseline_policy)
        tag = str(baseline.get("version_tag", "dict-v2026.12.01-base"))
        return VersionProfile(
            version_tag=tag,
            config_hash=dictionary_config_hash(baseline),
            canary_percent=0,
            status="BASELINE_ACTIVE",
            policy_payload=baseline,
        )

    def _post_transition_invalidation(
        self, state: RolloutState
    ) -> tuple[dict[str, object], ...]:
        """Rebind default modules to baseline after a transition; canary stays registered."""
        self._bind_default_baseline(state)
        reports: list[dict[str, object]] = []
        baseline = state.baseline
        if baseline is None:
            return tuple(reports)
        if self.alias_service is not None:
            reports.append(
                {
                    "module": "filler_alias_graph",
                    "active_config_hash": self.alias_service.active_config_hash,
                    "registered_versions": list(self.alias_service.registered_versions()),
                }
            )
        if self.toughness_service is not None:
            reports.append(
                {
                    "module": "toughness_floor_gate",
                    "active_config_hash": self.toughness_service.active_config_hash,
                    "registered_versions": list(self.toughness_service.registered_versions()),
                }
            )
        if self.ledger_service is not None:
            reports.append(
                {
                    "module": "weld_audit_ledger",
                    "active_config_hash": self.ledger_service.active_config_hash,
                }
            )
        for listener in self._extra_listeners:
            reports.append(listener(baseline.config_hash, baseline.version_tag))
        return tuple(reports)

    def history(self, limit: int = 20) -> list[RolloutRevisionRecord]:
        """Return recent rollout revision history."""
        return fetch_revision_history(self.store, limit=limit)
