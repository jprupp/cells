#!/usr/bin/env python3
"""Phase 1: schema, db, blobs, DAG, Unix socket API, and CLI round-trip."""

import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from cells.api import CellsAPI, DuplicateJobError, UnixHTTPServer, make_handler
from cells.blobs import ingest_blob_bytes, sha256_file
from cells.cli import main as cli_main
from cells.db import Database, validate_dag
from cells.paths import CellsPaths
from cells.schema import ValidationError, load_hosts, parse_job_toml

JOB_OK = b"""
[job]
id = "ok-job"
project = "t"

[resources]
vcpus = 2
memory_mb = 1024
disk_gb = 8

[requirements]
runtime = "vm"
need = ["kvm"]

[image]
from = "cache:test/base"

[vm]
"""


class Phase1(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.paths = CellsPaths(Path(self.tmp.name) / "cells")
        self.db = Database(self.paths)
        self.addCleanup(self.db.close)
        self.hosts = load_hosts(ROOT / "examples" / "hosts.toml")
        self.api = CellsAPI(self.paths, self.db, hosts=self.hosts)

    def test_load_fleet_hosts(self):
        names = [h.name for h in self.hosts]
        self.assertEqual(names, ["laptop", "desktop", "hub"])
        laptop = self.hosts[0]
        self.assertTrue(laptop.stop_on_battery)
        self.assertIn("192.0.2.1", laptop.allowed_gateways)

    def test_manifest_defaults_and_rejections(self):
        m = parse_job_toml(JOB_OK)
        self.assertEqual(m.network, "none")
        self.assertEqual(m.firmware, "bios")
        self.assertEqual(m.priority, 50)
        self.assertTrue(m.avoid_production)
        self.assertFalse(m.outputs_enabled)
        self.assertEqual(m.vcpus, 2)
        self.assertEqual(m.min_vcpus, 2)
        self.assertEqual(m.effective_min_vcpus, 2)

        m_flex = parse_job_toml(
            b'[job]\nid="flex"\n[resources]\nvcpus=4\nmin_vcpus=2\n'
            b'[requirements]\navoid_production="prefer"\n[image]\nfrom="cache:x"\n'
        )
        self.assertEqual(m_flex.vcpus, 4)
        self.assertEqual(m_flex.min_vcpus, 2)
        self.assertEqual(m_flex.effective_min_vcpus, 2)
        self.assertEqual(m_flex.avoid_production, "prefer")
        roundtrip = parse_job_toml(
            b'[job]\nid="flex2"\n[resources]\nvcpus=4\nmin_vcpus=1\n'
            b'[requirements]\navoid_production=false\n[image]\nfrom="cache:x"\n'
        )
        self.assertEqual(roundtrip.avoid_production, False)
        self.assertEqual(roundtrip.min_vcpus, 1)
        from cells.schema import JobManifest
        self.assertEqual(JobManifest.from_dict(m_flex.to_dict()).avoid_production, "prefer")
        self.assertEqual(JobManifest.from_dict(m_flex.to_dict()).min_vcpus, 2)

        bad_cases = [
            # invalid job.id
            b'[job]\nid="../x"\n[image]\nfrom="cache:x"\n',
            b'[job]\nid="BadUpper"\n[image]\nfrom="cache:x"\n',
            b'[job]\nid="' + b"a" * 65 + b'"\n[image]\nfrom="cache:x"\n',
            # mutually exclusive seed_iso + user_data
            b'[job]\n[image]\nfrom="cache:x"\n[vm]\nseed_iso="a.iso"\nuser_data="b.yaml"\n',
            # needs_outputs not subset of after
            b'[job]\nneeds_outputs=["missing"]\n[image]\nfrom="cache:x"\n',
            # guest_tools forbidden
            b'[job]\n[resources]\nguest_tools={}\n[image]\nfrom="cache:x"\n',
            # unknown top-level section
            b'[job]\n[image]\nfrom="cache:x"\n[evil]\nx=1\n',
            # invalid network / firmware / runtime / resources
            b'[job]\n[image]\nfrom="cache:x"\n[vm]\nnetwork="bridge"\n',
            b'[job]\n[image]\nfrom="cache:x"\n[vm]\nfirmware="coreboot"\n',
            b'[job]\n[image]\nfrom="cache:x"\n[requirements]\nruntime="docker"\n',
            b'[job]\n[image]\nfrom="cache:x"\n[resources]\nvcpus=0\n',
            b'[job]\n[image]\nfrom="cache:x"\n[resources]\nvcpus=2\nmin_vcpus=0\n',
            b'[job]\n[image]\nfrom="cache:x"\n[resources]\nvcpus=2\nmin_vcpus=3\n',
            b'[job]\n[image]\nfrom="cache:x"\n[requirements]\navoid_production="maybe"\n',
            b'[job]\n[image]\nfrom="cache:x"\n[resources]\nmemory_mb=64\n',
            b'[job]\n[image]\nfrom="cache:x"\n[vm]\nseed_iso="../../etc/passwd"\n',
        ]
        for raw in bad_cases:
            with self.assertRaises(ValidationError, msg=raw.decode()):
                parse_job_toml(raw)

        # Symlink escaping bundle must be rejected
        bdir = Path(self.tmp.name) / "symbundle"
        (bdir / "inputs").mkdir(parents=True)
        outside = Path(self.tmp.name) / "secret.txt"
        outside.write_text("secret")
        (bdir / "inputs" / "seed.iso").symlink_to(outside)
        with self.assertRaises(ValidationError):
            parse_job_toml(
                b'[job]\n[image]\nfrom="cache:x"\n[vm]\nseed_iso="inputs/seed.iso"\n',
                bundle_dir=bdir,
            )

    def test_blob_dedup_and_hash_mismatch(self):
        b1 = Path(self.tmp.name) / "b1"
        b2 = Path(self.tmp.name) / "b2"
        payload = b"x" * (10 << 20)
        for b, jid in ((b1, "b1"), (b2, "b2")):
            (b / "inputs").mkdir(parents=True)
            (b / "job.toml").write_bytes(
                JOB_OK.replace(b'id = "ok-job"', f'id = "{jid}"'.encode())
                + b'inputs_iso = "inputs/shared.iso"\n'
            )
            (b / "inputs" / "shared.iso").write_bytes(payload)
        j1 = self.api.submit_bundle(b1)
        j2 = self.api.submit_bundle(b2)
        self.assertNotEqual(j1, j2)
        blobs = list(self.paths.blobs.iterdir())
        self.assertEqual(len(blobs), 1)
        with self.assertRaises(ValidationError):
            ingest_blob_bytes(self.paths, self.db, "0" * 64, b"wrong")

    def test_batch_dag_atomic_rejection_and_cascade(self):
        p = Path(self.tmp.name) / "parent"
        c = Path(self.tmp.name) / "child"
        g = Path(self.tmp.name) / "grandchild"
        for d in (p, c, g):
            d.mkdir()

        # Cyclic batch rejected atomically (0 inserted)
        (p / "job.toml").write_bytes(
            JOB_OK.replace(b'id = "ok-job"', b'id = "cyc-a"\nafter = ["cyc-b"]')
        )
        (c / "job.toml").write_bytes(
            JOB_OK.replace(b'id = "ok-job"', b'id = "cyc-b"\nafter = ["cyc-a"]')
        )
        with self.assertRaises(ValidationError):
            self.api.submit_batch([p, c])
        self.assertEqual(self.db.list_jobs(), [])

        # Missing parent rejected atomically (0 inserted)
        (p / "job.toml").write_bytes(
            JOB_OK.replace(b'id = "ok-job"', b'id = "orphan"\nafter = ["does-not-exist"]')
        )
        with self.assertRaises(ValidationError):
            self.api.submit_batch([p])
        self.assertEqual(self.db.list_jobs(), [])

        # Valid 3-node chain + cascade fail
        (p / "job.toml").write_bytes(JOB_OK.replace(b'id = "ok-job"', b'id = "parent"'))
        (c / "job.toml").write_bytes(
            JOB_OK.replace(
                b'id = "ok-job"',
                b'id = "child"\nafter = ["parent"]\nneeds_outputs = ["parent"]',
            )
        )
        (g / "job.toml").write_bytes(
            JOB_OK.replace(b'id = "ok-job"', b'id = "grandchild"\nafter = ["child"]')
        )
        ids = self.api.submit_batch([p, c, g])
        self.assertEqual(ids, ["parent", "child", "grandchild"])

        # Duplicate job id rejected
        with self.assertRaises(DuplicateJobError):
            self.api.submit_bundle(p)

        self.api.cancel_job("parent")
        self.assertEqual(self.db.get_job("parent")["state"], "canceled")
        self.assertEqual(self.db.get_job("child")["state"], "failed")
        self.assertEqual(self.db.get_job("child")["reason"], "dependency_failed:parent")
        self.assertEqual(self.db.get_job("grandchild")["state"], "failed")
        self.assertEqual(self.db.get_job("grandchild")["reason"], "dependency_failed:child")

    def test_socket_api_and_cli_roundtrip(self):
        sock = Path(self.tmp.name) / "cells.sock"
        server = UnixHTTPServer(sock, make_handler(self.api))
        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

        self.assertEqual(sock.stat().st_mode & 0o777, 0o660)

        bdir = Path(self.tmp.name) / "cli-job"
        (bdir / "inputs").mkdir(parents=True)
        (bdir / "inputs" / "seed.iso").write_bytes(b"iso-content")
        (bdir / "job.toml").write_bytes(
            JOB_OK.replace(b'id = "ok-job"', b'id = "cli-1"') + b'seed_iso = "inputs/seed.iso"\n'
        )

        old_env = os.environ.get("CELLS_SOCKET")
        os.environ["CELLS_SOCKET"] = str(sock)
        try:
            self.assertEqual(cli_main(["submit", str(bdir)]), 0)
            # Duplicate submit returns non-zero (409)
            self.assertEqual(cli_main(["submit", str(bdir)]), 1)
            self.assertEqual(cli_main(["status", "cli-1", "--json"]), 0)
            self.assertEqual(cli_main(["workers", "--json"]), 0)
            self.assertEqual(cli_main(["worker", "pause", "laptop", "--drain"]), 0)
            self.assertEqual(self.db.worker_paused("laptop"), (True, False))
            self.assertEqual(cli_main(["worker", "resume", "laptop"]), 0)
            self.assertEqual(self.db.worker_paused("laptop"), (False, False))
            self.assertEqual(cli_main(["cancel", "cli-1"]), 0)
            self.assertEqual(self.db.get_job("cli-1")["state"], "canceled")
        finally:
            if old_env is None:
                os.environ.pop("CELLS_SOCKET", None)
            else:
                os.environ["CELLS_SOCKET"] = old_env


if __name__ == "__main__":
    unittest.main()
