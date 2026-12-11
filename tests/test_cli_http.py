"""End-to-end tests for CLI commands, in-process HTTP router, and ephemeral HTTP smoke."""

from __future__ import annotations

from contextlib import redirect_stdout
import io
import json
import threading
import unittest
import urllib.request

from trashrack_head_reduce.cli import main as cli_main
from trashrack_head_reduce.engine import TrashrackAlignmentEngine
from trashrack_head_reduce.http_api import TrashrackRouter, build_http_server


class TestCliAndHttpApi(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = TrashrackAlignmentEngine(db_path=":memory:")
        self.router = TrashrackRouter(self.engine)

    def tearDown(self) -> None:
        self.engine.close()

    def test_cli_demo_emits_passing_json_summary(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(["demo"])
        self.assertEqual(code, 0)
        payload = json.loads(buf.getvalue())
        self.assertTrue(payload["parity"]["passed"])
        self.assertEqual(payload["cycle"]["future_leaked_count"], 1)
        self.assertEqual(payload["cycle"]["masked_count"], 3)

    def test_cli_bench_and_fault_replay_succeed(self) -> None:
        bench_buf = io.StringIO()
        with redirect_stdout(bench_buf):
            code_b = cli_main(["bench", "--items", "120", "--batches", "4"])
        self.assertEqual(code_b, 0)
        bench_data = json.loads(bench_buf.getvalue())
        self.assertEqual(bench_data["total_items"], 120)

        replay_buf = io.StringIO()
        with redirect_stdout(replay_buf):
            code_f = cli_main(["fault-replay"])
        self.assertEqual(code_f, 0)
        replay_data = json.loads(replay_buf.getvalue())
        self.assertTrue(replay_data["passed"])

    def test_http_healthz_routes_and_not_found(self) -> None:
        status_h, body_h = self.router.dispatch("GET", "/healthz")
        self.assertEqual(status_h, 200)
        self.assertEqual(body_h["status"], "ok")
        self.assertEqual(body_h["active_rule_version"], 1)

        status_r, body_r = self.router.dispatch("GET", "/routes")
        self.assertEqual(status_r, 200)
        paths = {item["path"] for item in body_r["routes"]}
        self.assertIn("/api/v1/trashrack/bays", paths)
        self.assertIn("/api/v1/trashrack/rollback", paths)

        status_404, body_404 = self.router.dispatch("GET", "/api/v1/trashrack/unknown")
        self.assertEqual(status_404, 404)
        self.assertEqual(body_404["error"], "route_not_found")

    def test_http_submit_bays_idempotent_state_and_audit(self) -> None:
        req = {
            "batch_key": "http-b-01",
            "watermark_ms": 2000,
            "readings": [
                {
                    "sample_id": "S1",
                    "bay_id": "BAY-01",
                    "panel_id": "P-A",
                    "ts_ms": 1500,
                    "upstream_mm": 1850240.0,
                    "downstream_mm": 1850000.0,
                    "flow_cms": 34.0,
                },
                {
                    "sample_id": "S2",
                    "bay_id": "BAY-02",
                    "panel_id": "P-B",
                    "ts_ms": 1600,
                    "upstream_mm": 1850310.0,
                    "downstream_mm": 1850000.0,
                    "flow_cms": 31.0,
                },
            ],
        }
        raw = json.dumps(req).encode("utf-8")
        st1, res1 = self.router.dispatch("POST", "/api/v1/trashrack/bays", raw)
        st2, res2 = self.router.dispatch("POST", "/api/v1/trashrack/bays", raw)
        self.assertEqual(st1, 200)
        self.assertEqual(st2, 200)
        self.assertFalse(res1["idempotent_replay"])
        self.assertTrue(res2["idempotent_replay"])
        self.assertEqual(res1["checkpoint_digest"], res2["checkpoint_digest"])

        st_state, state_body = self.router.dispatch("GET", "/api/v1/trashrack/state")
        self.assertEqual(st_state, 200)
        self.assertEqual(state_body["reduction_snapshot"]["total_active"], 2)

        st_audit, audit_body = self.router.dispatch("GET", "/api/v1/trashrack/audit?limit=10")
        self.assertEqual(st_audit, 200)
        self.assertEqual(audit_body["commit_count"], 1)

    def test_http_rollback_propagates_rule_version_and_isolates_state(self) -> None:
        req_rb = json.dumps({"target_version": 2, "expected_active_revision": 1}).encode("utf-8")
        st_rb, body_rb = self.router.dispatch("POST", "/api/v1/trashrack/rollback", req_rb)
        self.assertEqual(st_rb, 200)
        self.assertEqual(body_rb["active_rule"]["rule_version"], 2)

        st_state, state_body = self.router.dispatch("GET", "/api/v1/trashrack/state")
        self.assertEqual(st_state, 200)
        self.assertEqual(state_body["active_rule"]["rule_version"], 2)
        self.assertEqual(state_body["rake_accumulator"]["rule_version"], 2)

        bad_rb = json.dumps({"target_version": 1, "expected_active_revision": 999}).encode("utf-8")
        st_conflict, _ = self.router.dispatch("POST", "/api/v1/trashrack/rollback", bad_rb)
        self.assertEqual(st_conflict, 409)

    def test_http_retract_restores_snapshot_and_handles_missing(self) -> None:
        payload = json.dumps(
            {
                "batch_key": "http-ret-01",
                "watermark_ms": 2000,
                "readings": [
                    {
                        "sample_id": "R1",
                        "bay_id": "BAY-01",
                        "panel_id": "P-A",
                        "ts_ms": 1200,
                        "upstream_mm": 1850200.0,
                        "downstream_mm": 1850000.0,
                    }
                ],
            }
        ).encode("utf-8")
        self.router.dispatch("POST", "/api/v1/trashrack/bays", payload)
        st_ok, res_ok = self.router.dispatch(
            "POST",
            "/api/v1/trashrack/retract",
            json.dumps({"batch_key": "http-ret-01"}).encode("utf-8"),
        )
        self.assertEqual(st_ok, 200)
        self.assertTrue(res_ok["reducer_updated"])
        self.assertEqual(res_ok["snapshot"]["total_active"], 0)

        st_miss, _ = self.router.dispatch(
            "POST",
            "/api/v1/trashrack/retract",
            json.dumps({"batch_key": "nope"}).encode("utf-8"),
        )
        self.assertEqual(st_miss, 404)

    def test_ephemeral_localhost_http_server_smoke(self) -> None:
        server = build_http_server("127.0.0.1", 0, self.engine)
        port = server.server_address[1]
        thread = threading.Thread(
            target=server.serve_forever,
            kwargs={"poll_interval": 0.01},
            daemon=True,
        )
        thread.start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=2) as resp:
                self.assertEqual(resp.status, 200)
                data = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(data["status"], "ok")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
