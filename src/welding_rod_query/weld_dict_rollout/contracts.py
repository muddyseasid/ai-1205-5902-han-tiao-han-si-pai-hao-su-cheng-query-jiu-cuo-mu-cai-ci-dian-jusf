"""Data contracts for M6 weld_dict_rollout."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

# Split group labels assigned to every query by the stable hash router.
SPLIT_GROUP_BASELINE = "baseline"
SPLIT_GROUP_CANARY = "canary"
VALID_SPLIT_GROUPS = (SPLIT_GROUP_BASELINE, SPLIT_GROUP_CANARY)


@dataclass(frozen=True)
class VersionProfile:
    """One dictionary version simultaneously serving a fixed share of queries."""

    version_tag: str
    config_hash: str
    canary_percent: int
    status: str
    policy_payload: dict[str, Any]

    def to_dict(self) -> dict[str, object]:
        """Serialize a version profile into a JSON-compatible dictionary."""
        return {
            "version_tag": self.version_tag,
            "config_hash": self.config_hash,
            "canary_percent": self.canary_percent,
            "status": self.status,
            "policy_payload": dict(self.policy_payload),
        }


@dataclass(frozen=True)
class RolloutState:
    """Active dual-version rollout state persisted in SQLite WAL.

    The baseline and canary versions coexist. ``canary_percent`` only controls
    routing; it never replaces the baseline dictionary, so a zero-percent
    canary publish leaves every query on the baseline version.
    """

    revision: int
    version_tag: str
    config_hash: str
    canary_percent: int
    status: str
    policy_payload: dict[str, Any]
    updated_at: str
    journal_mode: str = "wal"
    baseline: VersionProfile | None = None
    canary: VersionProfile | None = None
    routing_salt: str = "weld-dict-split-2026"
    circuit_breaker_config: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, object]:
        """Serialize rollout state into JSON-compatible dictionary."""
        return {
            "revision": self.revision,
            "version_tag": self.version_tag,
            "config_hash": self.config_hash,
            "canary_percent": self.canary_percent,
            "status": self.status,
            "updated_at": self.updated_at,
            "journal_mode": self.journal_mode,
            "policy_payload": dict(self.policy_payload),
            "baseline": self.baseline.to_dict() if self.baseline is not None else None,
            "canary": self.canary.to_dict() if self.canary is not None else None,
            "routing_salt": self.routing_salt,
            "circuit_breaker_config": dict(self.circuit_breaker_config),
        }


@dataclass(frozen=True)
class RolloutRevisionRecord:
    """Immutable audit row for a single canary publish/revert/circuit-break transition."""

    revision: int
    parent_revision: int
    action: str
    version_tag: str
    config_hash: str
    canary_percent: int
    operator: str
    reason: str
    created_at: str


@dataclass(frozen=True)
class RolloutTransitionResult:
    """Result returned by publish_canary, revert_canary, or trip_circuit_breaker."""

    state: RolloutState
    action: str
    parent_revision: int
    invalidated_modules: tuple[dict[str, object], ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, object]:
        """Serialize rollout transition result into JSON-compatible dictionary."""
        return {
            "action": self.action,
            "parent_revision": self.parent_revision,
            "state": self.state.to_dict(),
            "invalidated_modules": list(self.invalidated_modules),
        }


@dataclass(frozen=True)
class SplitRoutingDecision:
    """Stable per-query routing outcome pinning one query to one dictionary version."""

    routing_key: str
    bucket: int
    bucket_space: int
    split_group: str
    version_tag: str
    config_hash: str
    canary_percent: int

    def to_dict(self) -> dict[str, object]:
        """Serialize the routing decision into a JSON-compatible dictionary."""
        return {
            "routing_key": self.routing_key,
            "bucket": self.bucket,
            "bucket_space": self.bucket_space,
            "split_group": self.split_group,
            "version_tag": self.version_tag,
            "config_hash": self.config_hash,
            "canary_percent": self.canary_percent,
        }


@dataclass(frozen=True)
class VersionGroupMetrics:
    """Audit metrics for one (dictionary version, split group) combination."""

    version_tag: str
    config_hash: str
    split_group: str
    total_queries: int
    blocked_query_count: int
    no_available_count: int
    block_rate: float
    no_available_rate: float

    def to_dict(self) -> dict[str, object]:
        """Serialize version-group metrics into a JSON-compatible dictionary."""
        return {
            "version_tag": self.version_tag,
            "config_hash": self.config_hash,
            "split_group": self.split_group,
            "total_queries": self.total_queries,
            "blocked_query_count": self.blocked_query_count,
            "no_available_count": self.no_available_count,
            "block_rate": round(self.block_rate, 6),
            "no_available_rate": round(self.no_available_rate, 6),
        }


@dataclass(frozen=True)
class CircuitBreakerEvaluation:
    """Result of evaluating canary-group ratios against configured trip limits."""

    tripped: bool
    reason: str
    canary_metrics: VersionGroupMetrics | None
    thresholds: dict[str, Any]
    transition: RolloutTransitionResult | None = None

    def to_dict(self) -> dict[str, object]:
        """Serialize the circuit breaker evaluation into a JSON-compatible dictionary."""
        return {
            "tripped": self.tripped,
            "reason": self.reason,
            "thresholds": dict(self.thresholds),
            "canary_metrics": self.canary_metrics.to_dict()
            if self.canary_metrics is not None
            else None,
            "transition": self.transition.to_dict() if self.transition is not None else None,
        }
