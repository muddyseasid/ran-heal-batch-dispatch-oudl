"""End-to-end integration tests for CLI subcommands and live ThreadingHTTPServer API."""

from __future__ import annotations

import base64
import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path

from ran_heal_frames.cli import main as cli_main
from ran_heal_frames.coordinator import (
    RanHealPipeline,
    build_sample_heal_stream,
    slice_bytes,
)
from ran_heal_frames.http_api import create_http_server


class TestCliAndHttpApi(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ran_http_test_")
        self.pipeline = RanHealPipeline(Path(self._tmp.name) / "http_data")
        self.server = create_http_server("127.0.0.1", 0, self.pipeline)
        self.port = self.server.server_address[1]
        self.base_url = f"http://127.0.0.1:{self.port}"
        self._thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self._thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self._thread.join(timeout=3.0)
        self.pipeline.close()
        self._tmp.cleanup()

    def _http_json(
        self, method: str, path: str, payload: dict | None = None
    ) -> tuple[int, dict]:
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(
            f"{self.base_url}{path}", data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def test_cli_demo_bench_and_fuzz_succeed_with_json_ok(self) -> None:
        with tempfile.TemporaryDirectory(prefix="ran_cli_test_") as cli_dir:
            for argv in (
                ["demo", "--data-dir", cli_dir],
                ["bench", "--items", "120", "--data-dir", cli_dir],
                ["fuzz", "--seed", "7", "--iterations", "6"],
            ):
                buf = io.StringIO()
                with redirect_stdout(buf):
                    code = cli_main(argv)
                self.assertEqual(code, 0)
                parsed = json.loads(buf.getvalue())
                self.assertTrue(parsed["ok"])

    def test_http_healthz_and_routes_endpoints(self) -> None:
        status, health = self._http_json("GET", "/healthz")
        self.assertEqual(status, 200)
        self.assertTrue(health["ok"])
        self.assertEqual(health["active_topology_version"], 1)

        r_status, routes_body = self._http_json("GET", "/routes")
        self.assertEqual(r_status, 200)
        paths = {entry["path"] for entry in routes_body["routes"]}
        self.assertIn("/healthz", paths)
        self.assertIn("/api/v1/topology/versions", paths)
        self.assertIn("/api/v1/sessions", paths)
        self.assertIn("/api/v1/orders", paths)

    def test_http_streaming_session_commit_and_neighbor_conflict_block(self) -> None:
        # Open session for gNB-BJ-001 and stream BOM/CJK/CRLF payload in small chunks.
        st1, _ = self._http_json(
            "POST", "/api/v1/sessions", {"session_id": "http-s1", "ne_id": "gNB-BJ-001"}
        )
        self.assertEqual(st1, 201)
        raw1 = build_sample_heal_stream("gNB-BJ-001", "reboot_bbu")
        for piece in slice_bytes(raw1, "random", seed=33):
            cst, _ = self._http_json(
                "POST",
                "/api/v1/sessions/http-s1/chunks",
                {"chunk_b64": base64.b64encode(piece).decode("ascii")},
            )
            self.assertEqual(cst, 200)
        fst1, fin1 = self._http_json("POST", "/api/v1/sessions/http-s1/finish", {})
        self.assertEqual(fst1, 200)
        self.assertEqual(len(fin1["committed_orders"]), 2)

        # Neighbor gNB-BJ-002 disruptive action must be blocked and quarantined.
        self._http_json(
            "POST", "/api/v1/sessions", {"session_id": "http-s2", "ne_id": "gNB-BJ-002"}
        )
        raw2 = build_sample_heal_stream("gNB-BJ-002", "reset_rru")
        self._http_json(
            "POST",
            "/api/v1/sessions/http-s2/chunks",
            {"chunk_b64": base64.b64encode(raw2).decode("ascii")},
        )
        fst2, fin2 = self._http_json("POST", "/api/v1/sessions/http-s2/finish", {})
        self.assertEqual(fst2, 200)
        self.assertEqual(len(fin2["committed_orders"]), 1)  # only low-risk kpi_probe
        self.assertEqual(len(fin2["quarantined"]), 1)

        ost, orders_body = self._http_json("GET", "/api/v1/orders")
        self.assertEqual(ost, 200)
        self.assertEqual(len(orders_body["orders"]), 3)
        self.assertEqual(len(orders_body["active_leases"]), 1)

        qst, q_body = self._http_json("GET", "/api/v1/quarantine")
        self.assertEqual(qst, 200)
        self.assertGreaterEqual(len(q_body["records"]), 1)

    def test_http_topology_publish_cas_conflict_and_rollback_isolation(self) -> None:
        st, topo_list = self._http_json("GET", "/api/v1/topology/versions")
        self.assertEqual(st, 200)
        base = topo_list["versions"][0]

        # Open session locked on v1 with an uncommitted disruptive action.
        self._http_json(
            "POST", "/api/v1/sessions", {"session_id": "http-rb", "ne_id": "gNB-TJ-010"}
        )
        partial = (
            'event: alarm_ctx\ndata: {"alarm_id":"A-RB","ne_id":"gNB-TJ-010","cell_id":"C1","severity":"major","summary":"测试"}\n\n'
            'event: heal_action\ndata: {"action_seq":1,"ne_id":"gNB-TJ-010","command":"cell_lock","params":{},"risk_level":"high"}\n\n'
        )
        self._http_json(
            "POST", "/api/v1/sessions/http-rb/chunks", {"chunk_text": partial}
        )

        # Publish v2 succeeds; stale expected_version=1 returns 409 Conflict.
        pst, pub = self._http_json(
            "POST",
            "/api/v1/topology/versions",
            {
                "expected_version": 1,
                "cluster_id": base["cluster_id"],
                "description": "v2 expansion",
                "allowed_nes": base["allowed_nes"] + ["gNB-TJ-012"],
                "neighbors": base["neighbors"],
                "allowed_commands": base["allowed_commands"],
                "disruptive_commands": base["disruptive_commands"],
                "max_cluster_disruptive": 2,
            },
        )
        self.assertEqual(pst, 201)
        self.assertEqual(pub["topology"]["version"], 2)
        self.assertIn("http-rb", pub["invalidated_sessions"])

        conflict_st, _ = self._http_json(
            "POST",
            "/api/v1/topology/versions",
            {
                "expected_version": 1,
                "cluster_id": base["cluster_id"],
                "description": "stale writer",
                "allowed_nes": base["allowed_nes"],
                "neighbors": base["neighbors"],
                "allowed_commands": base["allowed_commands"],
                "disruptive_commands": base["disruptive_commands"],
            },
        )
        self.assertEqual(conflict_st, 409)

        rb_st, rb_body = self._http_json(
            "POST",
            "/api/v1/topology/rollback",
            {"expected_version": 2, "target_version": 1},
        )
        self.assertEqual(rb_st, 200)
        self.assertEqual(rb_body["topology"]["version"], 1)

        fst, fin = self._http_json("POST", "/api/v1/sessions/http-rb/finish", {})
        self.assertEqual(fst, 200)
        self.assertEqual(len(fin["committed_orders"]), 0)
        self.assertGreaterEqual(len(fin["quarantined"]), 1)

    def test_end_to_end_pipeline_three_way_split_equivalence(self) -> None:
        raw = build_sample_heal_stream("gNB-BJ-003", "cell_lock")
        results = {}
        for mode in ("whole", "single_byte", "random"):
            with tempfile.TemporaryDirectory(prefix="ran_eq_test_") as tmp_dir:
                pipe = RanHealPipeline(tmp_dir)
                try:
                    pipe.open_session("eq-sess", "gNB-BJ-003")
                    for piece in slice_bytes(raw, mode, seed=555):
                        pipe.feed_bytes("eq-sess", piece)
                    rep = pipe.finish_session("eq-sess")
                    results[mode] = (
                        rep["early_emitted"],
                        [
                            (o["action_seq"], o["ne_id"], o["command"], o["params"], o["rollback"])
                            for o in rep["committed_orders"]
                        ],
                        [q["fault_code"] for q in rep["quarantined"]],
                        rep["stitcher_stats"],
                    )
                finally:
                    pipe.close()
        self.assertEqual(results["whole"], results["single_byte"])
        self.assertEqual(results["whole"], results["random"])

    def test_http_unknown_route_and_missing_session_return_404(self) -> None:
        st_nf, _ = self._http_json("GET", "/api/v1/does-not-exist")
        self.assertEqual(st_nf, 404)
        st_ms, _ = self._http_json("POST", "/api/v1/sessions/no-such/finish", {})
        self.assertEqual(st_ms, 404)


if __name__ == "__main__":
    unittest.main()
