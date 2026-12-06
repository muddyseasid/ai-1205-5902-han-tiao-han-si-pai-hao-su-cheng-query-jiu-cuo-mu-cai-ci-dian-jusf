"""Unit tests for stable split routing, per-query version binding, and group metrics."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from welding_rod_query.base_metal_norm import BaseMetalNormService
from welding_rod_query.core import ConfigHashMismatchError, WeldSqliteStore
from welding_rod_query.electrode_code_lexer import ElectrodeLexerService
from welding_rod_query.filler_alias_graph import FillerAliasGraphService
from welding_rod_query.toughness_floor_gate import ToughnessFloorGateService
from welding_rod_query.weld_audit_ledger import WeldAuditLedgerService
from welding_rod_query.weld_dict_rollout import (
    SPLIT_GROUP_BASELINE,
    SPLIT_GROUP_CANARY,
    WeldDictRolloutService,
    resolve_routing_key,
    stable_bucket,
)
from welding_rod_query.weld_dict_rollout.split_router import DEFAULT_BUCKET_SPACE, route_query


class TestSplitRouter(unittest.TestCase):
    """Deterministic hash routing guarantees."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = WeldSqliteStore(Path(self._tmp.name) / "r.db")
        self.rollout = WeldDictRolloutService(store=self.store)
        self.baseline = self.rollout.active_state.baseline
        self.salt = self.rollout.routing_salt

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_resolve_routing_key_prefers_explicit_identity(self) -> None:
        """Explicit welder identity wins over query text and anonymous fallback."""
        self.assertEqual(
            resolve_routing_key("welder-77", "任意查询"),
            "welder-77",
        )
        self.assertEqual(
            resolve_routing_key("", "Q355B 用 507"),
            "query:Q355B 用 507",
        )
        self.assertEqual(
            resolve_routing_key(None, "", trace_id="trc_abc"),
            "trace:trc_abc",
        )
        self.assertEqual(resolve_routing_key(None, ""), "anonymous")

    def test_bucket_is_stable_and_within_space(self) -> None:
        """stable_bucket is deterministic for salt+key and bounded by bucket space."""
        bucket = stable_bucket("welder-1", self.salt)
        self.assertEqual(bucket, stable_bucket("welder-1", self.salt))
        self.assertNotEqual(bucket, stable_bucket("welder-2", self.salt))
        self.assertTrue(0 <= bucket < DEFAULT_BUCKET_SPACE)

    def test_zero_percent_forces_baseline_even_with_canary_registered(self) -> None:
        """A registered canary at 0% never captures a routed query."""
        self.rollout.publish_canary(expected_revision=1, canary_percent=0)
        state = self.rollout.active_state
        self.assertIsNotNone(state.canary)
        for idx in range(300):
            group, profile, _ = route_query(
                routing_key=f"welder-{idx}",
                canary_percent=0,
                baseline=state.baseline,
                canary=state.canary,
                salt=self.salt,
            )
            self.assertEqual(group, SPLIT_GROUP_BASELINE)
            self.assertEqual(profile.config_hash, state.baseline.config_hash)

    def test_hundred_percent_routes_everything_to_canary(self) -> None:
        """At 100% every identity lands in the canary group."""
        self.rollout.publish_canary(expected_revision=1, canary_percent=100)
        state = self.rollout.active_state
        for idx in range(200):
            group, profile, _ = route_query(
                routing_key=f"welder-{idx}",
                canary_percent=100,
                baseline=state.baseline,
                canary=state.canary,
                salt=self.salt,
            )
            self.assertEqual(group, SPLIT_GROUP_CANARY)
            self.assertEqual(profile.config_hash, state.canary.config_hash)

    def test_invalid_percent_rejected(self) -> None:
        """Router rejects percentages outside [0, 100]."""
        with self.assertRaises(ValueError):
            route_query(
                routing_key="w",
                canary_percent=101,
                baseline=self.baseline,
                canary=None,
                salt=self.salt,
            )


class TestPerQueryVersionBinding(unittest.TestCase):
    """M3/M4 bind to the routed dictionary version for one query only."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = WeldSqliteStore(Path(self._tmp.name) / "b.db")
        self.alias = FillerAliasGraphService()
        self.gate = ToughnessFloorGateService()
        self.ledger = WeldAuditLedgerService(store=self.store)
        self.rollout = WeldDictRolloutService(
            store=self.store,
            alias_service=self.alias,
            toughness_service=self.gate,
            ledger_service=self.ledger,
        )
        self.lexer = ElectrodeLexerService()
        self.metal_norm = BaseMetalNormService()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_rewrite_gate_and_audit_share_one_config_hash(self) -> None:
        """Rewrite result, gate result, and ledger entry carry the identical version hash."""
        self.rollout.publish_canary(expected_revision=1, canary_percent=100)
        decision = self.rollout.route("极地7018 507", routing_key="welder-canary")
        self.assertEqual(decision.split_group, SPLIT_GROUP_CANARY)

        lex = self.lexer.tokenize("极地7018 507焊条")
        metal = self.metal_norm.normalize("Q355NE")
        with self.rollout.bind_routed_version(decision):
            rewrite = self.alias.rewrite_query(lex, metal, decision.config_hash)
            gate = self.gate.evaluate(
                [c.spec for c in rewrite.candidates],
                metal,
                service_temp_c=-40,
                expected_config_hash=decision.config_hash,
            )
        self.assertEqual(rewrite.config_hash, decision.config_hash)
        self.assertEqual(rewrite.version_tag, decision.version_tag)
        self.assertEqual(gate.config_hash, decision.config_hash)
        self.assertEqual(gate.version_tag, decision.version_tag)

    def test_stale_hash_inside_binding_raises_mismatch(self) -> None:
        """Passing a non-routed hash while bound to another version raises a conflict."""
        self.rollout.publish_canary(expected_revision=1, canary_percent=100)
        state = self.rollout.active_state
        decision = self.rollout.route("极地7018", routing_key="welder-x")
        lex = self.lexer.tokenize("极地7018焊条")
        metal = self.metal_norm.normalize("Q355D")
        with self.rollout.bind_routed_version(decision):
            with self.assertRaises(ConfigHashMismatchError):
                self.alias.rewrite_query(lex, metal, state.baseline.config_hash)
            with self.assertRaises(ConfigHashMismatchError):
                self.gate.evaluate(
                    self.alias.list_specs()[:1],
                    metal,
                    service_temp_c=-20,
                    expected_config_hash=state.baseline.config_hash,
                )

    def test_binding_restores_baseline_after_context(self) -> None:
        """Exiting the routed context restores the baseline default binding."""
        baseline_hash = self.rollout.active_state.baseline.config_hash
        self.rollout.publish_canary(expected_revision=1, canary_percent=100)
        decision = self.rollout.route("焊材", routing_key="welder-y")
        with self.rollout.bind_routed_version(decision):
            self.assertEqual(self.alias.active_config_hash, decision.config_hash)
            self.assertEqual(self.gate.active_config_hash, decision.config_hash)
        self.assertEqual(self.alias.active_config_hash, baseline_hash)
        self.assertEqual(self.gate.active_config_hash, baseline_hash)


class TestVersionGroupAuditMetrics(unittest.TestCase):
    """Audit ratios are computed separately per version and split group."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = WeldSqliteStore(Path(self._tmp.name) / "m.db")
        self.ledger = WeldAuditLedgerService(store=self.store)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _entry(self, version: str, group: str, blocked: bool, no_available: bool) -> None:
        from welding_rod_query.arc_spec_calibrator import ArcSpecCalibratorService
        from welding_rod_query.arc_spec_calibrator.contracts import CandidateFeatureVector

        lexer = ElectrodeLexerService()
        metal_norm = BaseMetalNormService()
        graph = FillerAliasGraphService()
        gate = ToughnessFloorGateService()
        calibrator = ArcSpecCalibratorService()
        lex = lexer.tokenize("Q355D用E7018")
        metal = metal_norm.normalize("Q355D")
        rewrite = graph.rewrite_query(lex, metal)
        gate_res = gate.evaluate([c.spec for c in rewrite.candidates], metal, service_temp_c=-20)
        feats = [
            CandidateFeatureVector(c.code, 0.0, c.lexical_similarity, c.metallurgical_fit, 0.5)
            for c in rewrite.candidates
        ]
        cal = calibrator.calibrate_candidates(feats, lex.domain_token_coverage, metal.matched)
        # Re-tag the synthetic record to the requested version/group combination.
        object.__setattr__(rewrite, "config_hash", version)
        object.__setattr__(rewrite, "version_tag", version)
        entry = self.ledger.record_execution(
            raw_query="q",
            rewrite_result=rewrite,
            toughness_result=gate_res,
            calibration_report=cal,
            split_group=group,
            routing_key=f"{group}-{version}-key",
            no_available_filler=no_available,
        )
        # Pin the blocked flag deterministically for ratio aggregation control.
        with self.store.begin_immediate() as conn:
            conn.execute(
                """
                UPDATE audit_ledger_entries
                SET blocked_tickets_count = ?
                WHERE trace_id = ?
                """,
                (1 if blocked else 0, entry.trace_id),
            )
        return entry

    def test_metrics_grouped_by_version_and_split_group(self) -> None:
        """Ratios aggregate independently for each (version, group) combination."""
        # Baseline group: 4 queries, 1 blocked, 1 no-available.
        for i in range(4):
            self._entry(
                version="dict-base",
                group=SPLIT_GROUP_BASELINE,
                blocked=(i == 0),
                no_available=(i == 1),
            )
        # Canary group: 2 queries, both blocked, one no-available.
        for i in range(2):
            self._entry(
                version="dict-canary",
                group=SPLIT_GROUP_CANARY,
                blocked=True,
                no_available=(i == 0),
            )

        metrics = {
            (m.version_tag, m.split_group): m for m in self.ledger.get_version_group_metrics()
        }
        base = metrics[("dict-base", SPLIT_GROUP_BASELINE)]
        canary = metrics[("dict-canary", SPLIT_GROUP_CANARY)]

        self.assertEqual(base.total_queries, 4)
        self.assertEqual(base.blocked_query_count, 1)
        self.assertEqual(base.no_available_count, 1)
        self.assertAlmostEqual(base.block_rate, 0.25)
        self.assertAlmostEqual(base.no_available_rate, 0.25)

        self.assertEqual(canary.total_queries, 2)
        self.assertEqual(canary.blocked_query_count, 2)
        self.assertEqual(canary.no_available_count, 1)
        self.assertAlmostEqual(canary.block_rate, 1.0)
        self.assertAlmostEqual(canary.no_available_rate, 0.5)


if __name__ == "__main__":
    unittest.main()
