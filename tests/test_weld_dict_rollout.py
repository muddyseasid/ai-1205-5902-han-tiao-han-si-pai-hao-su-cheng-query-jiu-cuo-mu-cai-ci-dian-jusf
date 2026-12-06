"""Unit tests for M6 weld_dict_rollout dual-version split routing and circuit breaker."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from welding_rod_query.core import OptimisticLockConflictError, WeldSqliteStore
from welding_rod_query.filler_alias_graph import FillerAliasGraphService
from welding_rod_query.toughness_floor_gate import ToughnessFloorGateService
from welding_rod_query.weld_audit_ledger import WeldAuditLedgerService
from welding_rod_query.weld_dict_rollout import (
    SPLIT_GROUP_BASELINE,
    SPLIT_GROUP_CANARY,
    WeldDictRolloutService,
    stable_bucket,
)


class TestWeldDictRollout(unittest.TestCase):
    """Independent tests for M6 weld_dict_rollout without HTTP server."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "rollout.db"
        self.store = WeldSqliteStore(self.db_path)
        self.alias = FillerAliasGraphService()
        self.gate = ToughnessFloorGateService()
        self.ledger = WeldAuditLedgerService(store=self.store)
        self.rollout = WeldDictRolloutService(
            store=self.store,
            alias_service=self.alias,
            toughness_service=self.gate,
            ledger_service=self.ledger,
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_sqlite_wal_mode_enabled(self) -> None:
        """SQLite WAL journal mode is active on rollout store."""
        self.assertEqual(self.store.read_journal_mode(), "wal")
        self.assertEqual(self.rollout.active_state.revision, 1)

    def test_begin_immediate_optimistic_lock_rejects_stale_revision(self) -> None:
        """Stale expected_revision fails atomically with OptimisticLockConflictError."""
        res = self.rollout.publish_canary(expected_revision=1, canary_percent=25)
        self.assertEqual(res.state.revision, 2)

        with self.assertRaises(OptimisticLockConflictError) as ctx:
            self.rollout.publish_canary(expected_revision=1, canary_percent=50)
        self.assertEqual(ctx.exception.expected_revision, 1)
        self.assertEqual(ctx.exception.actual_revision, 2)
        self.assertEqual(self.rollout.active_state.revision, 2)

    def test_publish_registers_both_versions_without_global_cutover(self) -> None:
        """Publish keeps baseline as the module default while compiling the canary alongside."""
        base_hash = self.rollout.active_state.config_hash
        self.assertEqual(self.alias.active_config_hash, base_hash)
        self.assertEqual(self.gate.active_config_hash, base_hash)
        self.assertEqual(self.ledger.active_config_hash, base_hash)

        pub = self.rollout.publish_canary(expected_revision=1, canary_percent=25)
        canary_hash = pub.state.config_hash
        self.assertNotEqual(canary_hash, base_hash)
        self.assertEqual(len(pub.invalidated_modules), 3)

        # Both versions are compiled and available; default bindings remain baseline.
        self.assertIn(base_hash, self.alias.registered_versions())
        self.assertIn(canary_hash, self.alias.registered_versions())
        self.assertIn(base_hash, self.gate.registered_versions())
        self.assertIn(canary_hash, self.gate.registered_versions())
        self.assertEqual(self.alias.active_config_hash, base_hash)
        self.assertEqual(self.gate.active_config_hash, base_hash)
        self.assertEqual(self.ledger.active_config_hash, base_hash)
        self.assertEqual(pub.state.baseline.config_hash, base_hash)
        self.assertEqual(pub.state.canary.config_hash, canary_hash)

        rev = self.rollout.revert_canary(expected_revision=2, reason="test rollback")
        self.assertEqual(rev.state.revision, 3)
        self.assertIsNone(rev.state.canary)
        self.assertEqual(self.alias.active_config_hash, rev.state.config_hash)
        self.assertEqual(self.gate.active_config_hash, rev.state.config_hash)

    def test_zero_percent_canary_never_receives_traffic(self) -> None:
        """A newly published canary at 0% cannot leak into any query routing decision."""
        pub = self.rollout.publish_canary(expected_revision=1, canary_percent=0)
        self.assertEqual(pub.state.canary_percent, 0)
        canary_hash = pub.state.config_hash
        self.assertIn(canary_hash, self.alias.registered_versions())

        for idx in range(200):
            decision = self.rollout.route("Q355NE低温焊材", routing_key=f"welder-{idx:03d}")
            self.assertEqual(decision.split_group, SPLIT_GROUP_BASELINE)
            self.assertNotEqual(decision.config_hash, canary_hash)

    def test_stable_routing_pins_identity_across_refreshes(self) -> None:
        """The same routing identity always resolves to the same version and bucket."""
        self.rollout.publish_canary(expected_revision=1, canary_percent=25)
        first = self.rollout.route("极地7018", routing_key="welder-张师傅-工号77")
        for _ in range(20):
            again = self.rollout.route("极地7018", routing_key="welder-张师傅-工号77")
            self.assertEqual(again.bucket, first.bucket)
            self.assertEqual(again.split_group, first.split_group)
            self.assertEqual(again.config_hash, first.config_hash)

    def test_routing_share_approximates_configured_percentage(self) -> None:
        """Distinct identities split between versions close to the configured canary ratio."""
        self.rollout.publish_canary(expected_revision=1, canary_percent=30)
        groups = []
        for idx in range(2000):
            decision = self.rollout.route("低温焊材查询", routing_key=f"welder-{idx}")
            groups.append(decision.split_group)
        canary_share = groups.count(SPLIT_GROUP_CANARY) / len(groups)
        self.assertAlmostEqual(canary_share, 0.30, delta=0.04)

    def test_router_is_deterministic_for_same_salt_and_key(self) -> None:
        """stable_bucket returns identical buckets for identical salt and key."""
        salt = self.rollout.routing_salt
        self.assertEqual(
            stable_bucket("welder-1", salt),
            stable_bucket("welder-1", salt),
        )
        self.assertNotEqual(
            stable_bucket("welder-1", salt),
            stable_bucket("welder-2", salt),
        )

    def test_bound_version_pins_rewrite_and_gate_hashes(self) -> None:
        """Inside bind_routed_version, M3 and M4 report the routed dictionary hash."""
        pub = self.rollout.publish_canary(expected_revision=1, canary_percent=100)
        canary_hash = pub.state.config_hash
        decision = self.rollout.route("极地7018", routing_key="any-welder")
        self.assertEqual(decision.split_group, SPLIT_GROUP_CANARY)
        with self.rollout.bind_routed_version(decision):
            self.assertEqual(self.alias.active_config_hash, canary_hash)
            self.assertEqual(self.gate.active_config_hash, canary_hash)
        # Context exit restores baseline default binding.
        self.assertEqual(self.alias.active_config_hash, self.rollout.active_state.baseline.config_hash)

    def test_circuit_breaker_restores_baseline_and_notifies_listeners(self) -> None:
        """trip_circuit_breaker zeroes canary traffic and invokes custom listeners once per transition."""
        observed: list[tuple[str, str]] = []
        self.rollout.register_listener(lambda h, v: observed.append((h, v)) or {"hook": "ok"})
        self.rollout.publish_canary(expected_revision=1, canary_percent=40)
        cb = self.rollout.trip_circuit_breaker(expected_revision=2, reason="kv2 block spike")
        self.assertEqual(cb.action, "CIRCUIT_BREAK")
        self.assertEqual(cb.state.canary_percent, 0)
        self.assertEqual(cb.state.status, "CIRCUIT_BROKEN_BASELINE")
        # One listener notification per transition (publish + break).
        self.assertEqual(len(observed), 2)

        # After the break, every routing decision lands on baseline even though canary stays compiled.
        canary_hash = cb.state.canary.config_hash
        self.assertIn(canary_hash, self.alias.registered_versions())
        for idx in range(100):
            decision = self.rollout.route("低温焊材", routing_key=f"welder-{idx}")
            self.assertEqual(decision.split_group, SPLIT_GROUP_BASELINE)

    def test_atomic_snapshot_file_written_on_transition(self) -> None:
        """Rollout transition writes valid atomic JSON snapshot alongside SQLite DB."""
        self.rollout.publish_canary(expected_revision=1, canary_percent=30)
        snap = self.db_path.parent / "rollout_active_snapshot.json"
        self.assertTrue(snap.is_file())
        data = json.loads(snap.read_text(encoding="utf-8"))
        self.assertEqual(data["revision"], 2)
        self.assertEqual(data["canary_percent"], 30)
        self.assertIsNotNone(data["baseline"])
        self.assertIsNotNone(data["canary"])

    def test_invalid_canary_percent_raises_value_error(self) -> None:
        """Reject canary_percent outside [0, 100]."""
        with self.assertRaises(ValueError):
            self.rollout.publish_canary(expected_revision=1, canary_percent=120)

    def test_revision_history_records_parent_chain(self) -> None:
        """Revision history maintains accurate parent_revision lineage."""
        self.rollout.publish_canary(expected_revision=1, canary_percent=20)
        self.rollout.revert_canary(expected_revision=2)
        hist = self.rollout.history()
        self.assertEqual([h.revision for h in hist], [3, 2, 1])
        self.assertEqual([h.parent_revision for h in hist], [2, 1, 0])


if __name__ == "__main__":
    unittest.main()
