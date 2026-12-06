"""Public service facade for M4 toughness_floor_gate."""

from __future__ import annotations

import threading
from contextlib import contextmanager
from typing import Any, Iterator, Sequence

from welding_rod_query.base_metal_norm import NormalizedBaseMetal
from welding_rod_query.core import (
    ConfigHashMismatchError,
    compute_dictionary_config_hash,
    load_project_json,
)
from welding_rod_query.filler_alias_graph import FillerMetalSpec

from .contracts import ToughnessGateResult, ToughnessPolicyProfile
from .impact_guard import evaluate_filler_candidates


class ToughnessFloorGateService:
    """Enforces cryogenic Charpy KV2 floors and diffusible hydrogen limits.

    Holds one :class:`ToughnessPolicyProfile` per dictionary config_hash so the
    gate applied to a query always matches the dictionary version chosen by the
    M6 split router for that same query.
    """

    def __init__(
        self,
        initial_config_hash: str | None = None,
        initial_version_tag: str | None = None,
    ) -> None:
        defaults: dict[str, Any] = load_project_json("configs/welding_defaults.json")
        policies: dict[str, Any] = load_project_json("configs/welding_policies.json")
        self._baseline_policy: dict[str, Any] = dict(policies.get("baseline_policy", {}))
        self._default_max_hydrogen = float(defaults.get("default_max_hydrogen_ml", 5.0))

        version_tag = initial_version_tag or str(
            self._baseline_policy.get("version_tag", defaults.get("active_version", "base"))
        )
        config_hash = initial_config_hash or compute_dictionary_config_hash(self._baseline_policy)
        self._profiles: dict[str, ToughnessPolicyProfile] = {}
        self._default_config_hash = config_hash
        self._local = threading.local()
        self._profiles[config_hash] = self._build_profile(
            policy_payload=self._baseline_policy,
            config_hash=config_hash,
            version_tag=version_tag,
        )

    def _build_profile(
        self,
        policy_payload: dict[str, Any],
        config_hash: str,
        version_tag: str,
    ) -> ToughnessPolicyProfile:
        merged_floors = dict(self._baseline_policy.get("temperature_c_floors", {}))
        merged_floors.update(policy_payload.get("temperature_c_floors", {}))
        temp_floors = {int(k): float(v) for k, v in merged_floors.items()}

        merged_overrides = dict(self._baseline_policy.get("grade_temp_overrides", {}))
        merged_overrides.update(policy_payload.get("grade_temp_overrides", {}))

        return ToughnessPolicyProfile(
            config_hash=config_hash,
            version_tag=version_tag,
            temperature_c_floors=temp_floors,
            grade_overrides=merged_overrides,
            strict_kv2_margin_joules=float(policy_payload.get("strict_kv2_margin_joules", 0.0)),
            strict_hydrogen_margin_ml=float(policy_payload.get("strict_hydrogen_margin_ml", 0.0)),
            default_max_hydrogen_ml=self._default_max_hydrogen,
        )

    def _binding_stack(self) -> list[str]:
        stack = getattr(self._local, "bound_hashes", None)
        if stack is None:
            stack = []
            self._local.bound_hashes = stack
        return stack

    def _current_hash(self) -> str:
        stack = self._binding_stack()
        if stack:
            return stack[-1]
        return self._default_config_hash

    def _current_profile(self) -> ToughnessPolicyProfile:
        config_hash = self._current_hash()
        profile = self._profiles.get(config_hash)
        if profile is None:
            raise ConfigHashMismatchError(
                expected_hash=config_hash,
                actual_hash=self._default_config_hash,
                module_name="toughness_floor_gate",
            )
        return profile

    @contextmanager
    def bind_version(self, config_hash: str) -> Iterator[None]:
        """Bind all gate evaluations inside the context to one dictionary version."""
        if config_hash not in self._profiles:
            raise ConfigHashMismatchError(
                expected_hash=config_hash,
                actual_hash=self._default_config_hash,
                module_name="toughness_floor_gate",
            )
        stack = self._binding_stack()
        stack.append(config_hash)
        try:
            yield
        finally:
            stack.pop()

    def registered_versions(self) -> tuple[str, ...]:
        """Return config_hashes of all policy profiles currently available."""
        return tuple(sorted(self._profiles))

    @property
    def active_config_hash(self) -> str:
        """Return currently bound policy config_hash (thread-aware)."""
        return self._current_hash()

    @property
    def active_profile(self) -> ToughnessPolicyProfile:
        """Return active toughness policy profile for the bound version."""
        return self._current_profile()

    def invalidate_on_config_change(
        self,
        new_config_hash: str,
        version_tag: str,
        policy_payload: dict[str, Any] | None = None,
    ) -> dict[str, object]:
        """Register/refresh thresholds for new config_hash and pin it as default."""
        old_hash = self._default_config_hash
        effective_payload = dict(policy_payload) if policy_payload is not None else dict(self._baseline_policy)
        profile = self._build_profile(
            policy_payload=effective_payload,
            config_hash=new_config_hash,
            version_tag=version_tag,
        )
        self._profiles[new_config_hash] = profile
        self._default_config_hash = new_config_hash
        return {
            "module": "toughness_floor_gate",
            "old_config_hash": old_hash,
            "new_config_hash": new_config_hash,
            "version_tag": version_tag,
            "strict_kv2_margin_joules": profile.strict_kv2_margin_joules,
            "strict_hydrogen_margin_ml": profile.strict_hydrogen_margin_ml,
        }

    def register_version(
        self,
        config_hash: str,
        version_tag: str,
        policy_payload: dict[str, Any],
    ) -> dict[str, object]:
        """Compile and retain a policy profile without disturbing the default binding."""
        already_present = config_hash in self._profiles
        profile = self._build_profile(
            policy_payload=policy_payload,
            config_hash=config_hash,
            version_tag=version_tag,
        )
        self._profiles[config_hash] = profile
        return {
            "module": "toughness_floor_gate",
            "config_hash": config_hash,
            "version_tag": version_tag,
            "replaced_existing": already_present,
            "registered_versions": list(self.registered_versions()),
        }

    def evaluate(
        self,
        candidate_specs: Sequence[FillerMetalSpec],
        base_metal: NormalizedBaseMetal,
        service_temp_c: int,
        expected_config_hash: str | None = None,
    ) -> ToughnessGateResult:
        """Evaluate candidate filler specs against the bound version's thresholds."""
        profile = self._current_profile()
        if expected_config_hash is not None and expected_config_hash != profile.config_hash:
            raise ConfigHashMismatchError(
                expected_hash=expected_config_hash,
                actual_hash=profile.config_hash,
                module_name="toughness_floor_gate",
            )

        passed, blocked, req_kv2, max_h = evaluate_filler_candidates(
            specs=candidate_specs,
            profile=profile,
            base_metal=base_metal,
            service_temp_c=service_temp_c,
        )

        return ToughnessGateResult(
            config_hash=profile.config_hash,
            version_tag=profile.version_tag,
            canonical_grade=base_metal.canonical_grade,
            service_temp_c=service_temp_c,
            required_kv2_joules=req_kv2,
            max_hydrogen_ml=max_h,
            passed=tuple(passed),
            blocked_tickets=tuple(blocked),
        )
