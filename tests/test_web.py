#!/usr/bin/env python3
"""Tests for the read-only cells web monitoring server."""

import http.client
import json
import socket
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from cells.api import CellsAPI
from cells.cache import register_layer, set_image_ref
from cells.db import Database
from cells.paths import CellsPaths
from cells.schema import load_hosts
from cells.web import serve_web_unix


def _req(sock: Path, method: str, path: str, body: bytes | None = None) -> tuple[int, dict, bytes]:
    conn = http.client.HTTPConnection("localhost", timeout=10)
    conn.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    conn.sock.connect(str(sock))
    try:
        conn.request(method, path, body=body)
        resp = conn.getresponse()
        return resp.status, dict(resp.getheaders()), resp.read()
    finally:
        conn.close()


class TestCellsWeb(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.paths = CellsPaths(Path(self.tmp.name) / "cells")
        self.db = Database(self.paths)
        self.addCleanup(self.db.close)
        self.hosts = load_hosts(ROOT / "examples" / "hosts.toml")
        self.api = CellsAPI(self.paths, self.db, hosts=self.hosts)
        self.sock = Path(self.tmp.name) / "web.sock"
        self.srv = serve_web_unix(self.sock, self.api)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.addCleanup(self.srv.server_close)
        self.addCleanup(self.srv.shutdown)

    def test_static_assets_and_read_only_enforcement(self):
        self.assertEqual(self.sock.stat().st_mode & 0o777, 0o660)

        code, hdrs, body = _req(self.sock, "GET", "/")
        self.assertEqual(code, 200)
        self.assertIn(b"Cells", body)
        self.assertIn("text/html", hdrs.get("Content-Type", ""))
        self.assertIn("no-store", hdrs.get("Cache-Control", ""))

        for asset in ("/app.css", "/app.js", "/cells/", "/cells/app.css"):
            c, _, b = _req(self.sock, "GET", asset)
            self.assertEqual(c, 200, asset)
            self.assertGreater(len(b), 100)

        # Mutating methods MUST be rejected on web.sock
        for method in ("POST", "PUT", "DELETE"):
            c, _, _ = _req(self.sock, method, "/v1/jobs/submit", b"{}")
            self.assertEqual(c, 405, method)

    def test_telemetry_endpoints(self):
        now = time.time()
        self.db.record_worker_sample(
            {
                "ts": now - 60,
                "host": "laptop",
                "reachable": True,
                "mem_available_mb": 21000,
                "unfaulted_mb": 4096,
                "load1": 1.2,
                "spool_free_gb": 420.5,
                "active_jobs": 1,
                "on_battery": False,
                "network_ok": True,
            }
        )
        register_layer(self.db, "a" * 64, None, 1024 * 1024)
        set_image_ref(self.db, "example/ubuntu", "a" * 64)
        jid = self.api.submit_manifest(
            '[job]\nid="web-test-1"\nproject="example"\n[resources]\nvcpus=4\nmemory_mb=4096\ndisk_gb=16\n[image]\nfrom="cache:example/ubuntu"\n',
            {},
        )
        (self.paths.job_store(jid) / "job.log").write_text("line1\nline2\n", encoding="utf-8")

        c, _, raw = _req(self.sock, "GET", "/v1/overview")
        self.assertEqual(c, 200)
        ov = json.loads(raw)
        self.assertTrue(ov.get("hub_host"))
        self.assertEqual(ov["job_counts"]["queued"], 1)
        self.assertEqual(len(ov["workers"]), 3)
        laptop = next(w for w in ov["workers"] if w["host"] == "laptop")
        self.assertEqual(len(laptop["samples"]), 1)

        c, _, raw = _req(self.sock, "GET", f"/v1/jobs/{jid}/logs?stream=job&offset=0")
        self.assertEqual(c, 200)
        lg = json.loads(raw)
        self.assertEqual(lg["data"], "line1\nline2\n")
        self.assertEqual(lg["next_offset"], 12)

        c, _, raw = _req(self.sock, "GET", "/v1/cache")
        self.assertEqual(c, 200)
        ca = json.loads(raw)
        self.assertEqual(ca["ref_count"], 1)


if __name__ == "__main__":
    unittest.main()
