"""End-to-end integration, CLI, cross-module propagation, and HTTP server tests."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from welding_rod_query.cli import run_degraded, run_demo
from welding_rod_query.core import project_root_path
from welding_rod_query.server import WeldingQueryEngine, create_server


class TestEndToEndWeldingQuery(unittest.TestCase):
    """End-to-end tests spanning M1..M7, CLI, config propagation, and live HTTP server."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "e2e.db"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_full_pipeline_emoji_cycle_downgrade_and_toughness_gate(self) -> None:
        """End-to-end pipeline handles emoji offsets, SCC cycles, downgrade block, and KV2 gate."""
        engine = WeldingQueryEngine(db_path=self.db_path)
        res = engine.process_query(
            raw_query="🔥返修⚡Ｅ７０１８与Ｊ５０７互引能否代用422焊条",
            base_metal="Q460ND",
            service_temp_c=-40,
        )
        self.assertTrue(res["lexer"]["byte_offsets_verified"])
        self.assertEqual(res["base_metal"]["canonical_grade"], "Q460D")
        self.assertGreaterEqual(len(res["rewrite_graph"]["scc_cycles_broken"]), 1)
        self.assertGreaterEqual(len(res["rewrite_graph"]["blocked_downgrades"]), 1)
        rec_codes = [item["code"] for item in res["final_recommendations"]]
        self.assertNotIn("E4303", rec_codes)

    def test_canary_publish_serves_both_versions_and_routes_by_split_group(self) -> None:
        """Canary publish keeps baseline serving while canary traffic uses tightened gates."""
        engine = WeldingQueryEngine(db_path=self.db_path)
        base_hash = engine.rollout.active_state.config_hash

        # Warm ledger summary cache and alias graph cache on baseline
        before = engine.process_query(
            "极地7018 507焊条", base_metal="Q355NE", service_temp_c=-40, routing_key="welder-baseline"
        )
        self.assertEqual(before["config_hash"], base_hash)
        self.assertEqual(before["split_group"], "baseline")
        engine.ledger.get_summary()
        self.assertTrue(engine.ledger.has_cached_summary)

        # Publish arctic canary (revision 1 -> 2); module defaults stay on baseline.
        pub = engine.rollout.publish_canary(expected_revision=1, canary_percent=25)
        canary_hash = pub.state.config_hash
        self.assertNotEqual(canary_hash, base_hash)
        self.assertIn(canary_hash, engine.alias_graph.registered_versions())
        self.assertIn(canary_hash, engine.toughness_gate.registered_versions())
        self.assertEqual(engine.alias_graph.active_config_hash, base_hash)
        self.assertEqual(engine.toughness_gate.active_config_hash, base_hash)
        self.assertFalse(engine.ledger.has_cached_summary)

        # Force this query into the canary split group at 100% canary.
        engine.rollout.publish_canary(expected_revision=2, canary_percent=100)
        after = engine.process_query(
            "极地7018 507焊条", base_metal="Q355NE", service_temp_c=-40, routing_key="welder-canary"
        )
        self.assertEqual(after["split_group"], "canary")
        self.assertEqual(after["config_hash"], canary_hash)
        self.assertEqual(after["version_tag"], "dict-v2026.12.05-arctic")
        blocked = {t["filler_code"] for t in after["toughness_gate"]["blocked_tickets"]}
        self.assertIn("E5015", blocked)
        rec_codes = [r["code"] for r in after["final_recommendations"]]
        self.assertIn("E7018-1", rec_codes)

        # Audit metrics are separated by version and split group.
        metrics = engine.rollout.version_group_metrics()
        groups = {(m.version_tag, m.split_group) for m in metrics}
        self.assertIn(("dict-v2026.12.01-base", "baseline"), groups)
        self.assertIn(("dict-v2026.12.05-arctic", "canary"), groups)
        canary_metric = next(
            m for m in metrics if m.config_hash == canary_hash and m.split_group == "canary"
        )
        self.assertEqual(canary_metric.total_queries, 1)
        self.assertGreaterEqual(canary_metric.blocked_query_count, 1)

    def test_zero_percent_canary_publish_leaves_all_queries_on_baseline(self) -> None:
        """Publishing a new dictionary at 0% keeps every query pinned to baseline."""
        engine = WeldingQueryEngine(db_path=self.db_path)
        base_hash = engine.rollout.active_state.config_hash
        pub = engine.rollout.publish_canary(expected_revision=1, canary_percent=0)
        canary_hash = pub.state.config_hash
        self.assertNotEqual(canary_hash, base_hash)

        for idx in range(50):
            res = engine.process_query(
                "Q355NE用507焊条", service_temp_c=-40, routing_key=f"welder-{idx}"
            )
            self.assertEqual(res["split_group"], "baseline")
            self.assertEqual(res["config_hash"], base_hash)

    def test_same_routing_identity_keeps_version_across_refreshes(self) -> None:
        """A welder re-issuing the same identity never flips dictionary version mid-session."""
        engine = WeldingQueryEngine(db_path=self.db_path)
        engine.rollout.publish_canary(expected_revision=1, canary_percent=40)
        first = engine.process_query(
            "极地7018焊条", service_temp_c=-40, routing_key="welder-工号-0091"
        )
        expected_group = first["split_group"]
        expected_hash = first["config_hash"]
        for _ in range(15):
            again = engine.process_query(
                "极地7018焊条", service_temp_c=-40, routing_key="welder-工号-0091"
            )
            self.assertEqual(again["split_group"], expected_group)
            self.assertEqual(again["config_hash"], expected_hash)

    def test_canary_ratio_breach_trips_breaker_and_switches_traffic_to_baseline(self) -> None:
        """When canary ratios exceed limits, later queries switch back to baseline in one step."""
        engine = WeldingQueryEngine(db_path=self.db_path)
        base_hash = engine.rollout.active_state.config_hash
        engine.rollout.publish_canary(expected_revision=1, canary_percent=100)
        canary_hash = engine.rollout.active_state.config_hash
        min_samples = int(engine.rollout.circuit_breaker_config["min_canary_samples"])

        # Q355NE at -40C under the stricter arctic policy produces block tickets repeatedly.
        # Breaker cannot trip until min_canary_samples are recorded; it trips on that query.
        breaker = None
        for idx in range(min_samples):
            res = engine.process_query(
                "Q355NE低温用422和507焊条",
                base_metal="Q355NE",
                service_temp_c=-40,
                routing_key=f"canary-welder-{idx}",
            )
            self.assertEqual(res["config_hash"], canary_hash)
            self.assertEqual(res["split_group"], "canary")
            breaker = res["circuit_breaker"]

        self.assertIsNotNone(breaker)
        self.assertTrue(breaker["tripped"])
        self.assertEqual(engine.rollout.active_state.status, "CIRCUIT_BROKEN_BASELINE")
        self.assertEqual(engine.rollout.active_state.canary_percent, 0)
        canary_metric = breaker["canary_metrics"]
        self.assertEqual(canary_metric["total_queries"], min_samples)
        self.assertGreater(canary_metric["block_rate"], breaker["thresholds"]["max_block_rate"])

        # All subsequent queries go to baseline even with canary identities/hash still registered.
        follow_up = engine.process_query(
            "Q355NE低温用422和507焊条",
            base_metal="Q355NE",
            service_temp_c=-40,
            routing_key="canary-welder-0",
        )
        self.assertEqual(follow_up["split_group"], "baseline")
        self.assertEqual(follow_up["config_hash"], base_hash)
        self.assertIn(canary_hash, engine.alias_graph.registered_versions())

    def test_cli_demo_function_and_subprocess(self) -> None:
        """CLI demo executes welder_queries.json and emits valid JSON via module invocation."""
        payload = run_demo(db_path=self.db_path)
        self.assertEqual(payload["status"], "ok")
        self.assertEqual(payload["processed_count"], 4)

        root = project_root_path()
        proc = subprocess.run(
            [sys.executable, "-m", "welding_rod_query.cli", "demo"],
            cwd=str(root),
            env={"PYTHONPATH": str(root / "src"), "PATH": "/usr/bin:/bin:/usr/local/bin"},
            capture_output=True,
            text=True,
            check=True,
        )
        parsed = json.loads(proc.stdout)
        self.assertEqual(parsed["mode"], "demo")
        self.assertEqual(parsed["status"], "ok")

    def test_cli_degraded_function_and_subprocess(self) -> None:
        """CLI degraded executes dirty_welding_cases.json covering all 8 TRAP safeguards."""
        payload = run_degraded(db_path=self.db_path)
        self.assertEqual(payload["status"], "ok")
        self.assertEqual(payload["processed_count"], 4)
        cases = {c["case_id"]: c for c in payload["cases"]}
        self.assertTrue(cases["DIRTY-OFFSET-EMOJI"]["byte_offsets_verified"])
        self.assertTrue(cases["DIRTY-OOD-NONWELD"]["is_ood"])
        self.assertLess(cases["DIRTY-EXTREME-LOGITS"]["max_decimal_error"], 1e-6)

    def test_live_http_server_routes_and_query(self) -> None:
        """Live ThreadingHTTPServer on port 0 serves /healthz, /routes, /query, and /ledger/summary."""
        httpd, _ = create_server(host="127.0.0.1", port=0, db_path=self.db_path)
        port = httpd.server_address[1]
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                health = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(health["status"], "ok")
                self.assertEqual(health["journal_mode"], "wal")

            with urllib.request.urlopen(f"http://127.0.0.1:{port}/routes", timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                routes_doc = json.loads(resp.read().decode("utf-8"))
                self.assertGreaterEqual(len(routes_doc["routes"]), 6)

            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/v1/welding/query",
                data=json.dumps({"query": "Q345B用507焊条", "service_temp_c": -20}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                q_res = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(q_res["base_metal"]["canonical_grade"], "Q355B")

            with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/v1/welding/ledger/summary", timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                summary = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(summary["total_queries"], 1)
        finally:
            httpd.shutdown()
            httpd.server_close()
            thread.join(timeout=2)

    def test_live_http_canary_publish_optimistic_lock_conflict_and_revert(self) -> None:
        """Live HTTP server returns 409 on stale revision publish and supports clean revert."""
        httpd, _ = create_server(host="127.0.0.1", port=0, db_path=self.db_path)
        port = httpd.server_address[1]
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        try:
            pub_req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/v1/welding/canary/publish",
                data=json.dumps({"expected_revision": 1, "canary_percent": 25}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(pub_req, timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                pub_doc = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(pub_doc["state"]["revision"], 2)

            stale_req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/v1/welding/canary/publish",
                data=json.dumps({"expected_revision": 1, "canary_percent": 50}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as err_ctx:
                urllib.request.urlopen(stale_req, timeout=3)
            self.assertEqual(err_ctx.exception.code, 409)
            err_ctx.exception.close()

            rev_req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/v1/welding/canary/revert",
                data=json.dumps({"expected_revision": 2}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(rev_req, timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                rev_doc = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(rev_doc["state"]["revision"], 3)
                self.assertEqual(rev_doc["state"]["canary_percent"], 0)
        finally:
            httpd.shutdown()
            httpd.server_close()
            thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
