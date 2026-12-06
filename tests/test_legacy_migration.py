"""Regression tests for upgrading a legacy single-dictionary SQLite schema."""

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from welding_rod_query.core import WeldSqliteStore
from welding_rod_query.server import WeldingQueryEngine


class TestLegacySchemaMigration(unittest.TestCase):
    """Databases created before dual-version rollout upgrade without data loss."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "legacy.db"
        conn = sqlite3.connect(self.db_path)
        conn.executescript(
            """
            CREATE TABLE dict_active_state (
              slot_key TEXT PRIMARY KEY, revision INTEGER NOT NULL, version_tag TEXT NOT NULL,
              config_hash TEXT NOT NULL, canary_percent INTEGER NOT NULL, status TEXT NOT NULL,
              policy_json TEXT NOT NULL, updated_at TEXT NOT NULL);
            CREATE TABLE dict_rollout_revisions (
              revision INTEGER PRIMARY KEY, parent_revision INTEGER NOT NULL, action TEXT NOT NULL,
              version_tag TEXT NOT NULL, config_hash TEXT NOT NULL, canary_percent INTEGER NOT NULL,
              policy_json TEXT NOT NULL, operator TEXT NOT NULL, reason TEXT NOT NULL,
              created_at TEXT NOT NULL);
            CREATE TABLE cache_invalidation_events (
              event_id INTEGER PRIMARY KEY AUTOINCREMENT, revision INTEGER NOT NULL,
              config_hash TEXT NOT NULL, version_tag TEXT NOT NULL, target_module TEXT NOT NULL,
              status TEXT NOT NULL, created_at TEXT NOT NULL);
            CREATE TABLE audit_ledger_entries (
              trace_id TEXT PRIMARY KEY, raw_query TEXT NOT NULL, canonical_grade TEXT NOT NULL,
              service_temp_c INTEGER NOT NULL, config_hash TEXT NOT NULL, version_tag TEXT NOT NULL,
              selected_codes_json TEXT NOT NULL, blocked_tickets_count INTEGER NOT NULL,
              ood_rejected INTEGER NOT NULL, free_energy REAL NOT NULL, payload_json TEXT NOT NULL,
              created_at TEXT NOT NULL);
            """
        )
        conn.execute(
            "INSERT INTO dict_active_state VALUES "
            "('primary_welding_dict',1,'old-base','legacyhash',0,'BASELINE_ACTIVE','{}','2026-01-01')"
        )
        conn.execute(
            "INSERT INTO dict_rollout_revisions VALUES "
            "(1,0,'INIT_BASELINE','old-base','legacyhash',0,'{}','system','seed','2026-01-01')"
        )
        conn.execute(
            "INSERT INTO audit_ledger_entries VALUES "
            "('trc_legacy','旧查询','Q355B',-20,'legacyhash','old-base','[]',1,0,0.0,'{}','2026-01-01')"
        )
        conn.commit()
        conn.close()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_opening_store_migrates_columns_and_preserves_rows(self) -> None:
        """New split-routing columns appear and legacy audit rows survive."""
        store = WeldSqliteStore(self.db_path)
        conn = store.connect()
        try:
            ledger_cols = {r[1] for r in conn.execute("PRAGMA table_info(audit_ledger_entries)")}
            state_cols = {r[1] for r in conn.execute("PRAGMA table_info(dict_active_state)")}
        finally:
            conn.close()
        self.assertIn("split_group", ledger_cols)
        self.assertIn("routing_key", ledger_cols)
        self.assertIn("no_available_filler", ledger_cols)
        self.assertIn("baseline_json", state_cols)
        self.assertIn("canary_json", state_cols)

    def test_engine_synthesizes_baseline_and_serves_migrated_database(self) -> None:
        """A legacy active row becomes a baseline profile; queries and publish still work."""
        engine = WeldingQueryEngine(db_path=self.db_path)
        self.assertEqual(engine.rollout.active_state.baseline.version_tag, "old-base")
        self.assertIsNone(engine.rollout.active_state.canary)

        res = engine.process_query("Q345B用507焊条", service_temp_c=-20, routing_key="welder-1")
        self.assertEqual(res["split_group"], "baseline")

        legacy = next(
            e for e in engine.ledger.list_recent_entries() if e.trace_id == "trc_legacy"
        )
        self.assertEqual(legacy.split_group, "baseline")
        self.assertEqual(legacy.routing_key, "")
        self.assertFalse(legacy.no_available_filler)

        pub = engine.rollout.publish_canary(expected_revision=1, canary_percent=25)
        self.assertEqual(pub.state.revision, 2)
        self.assertIsNotNone(pub.state.baseline)
        self.assertIsNotNone(pub.state.canary)


if __name__ == "__main__":
    unittest.main()
