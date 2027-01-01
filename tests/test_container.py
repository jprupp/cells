#!/usr/bin/env python3
"""Tests for cells rootless Podman container runtime (requirements.runtime = 'container')."""

import io
import os
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from cells import remote_runner as rr
from cells.blobs import ingest_blob_bytes
from cells.cache import gc_blobs, gc_paths, image_path, import_image, publish_oci_archive
from cells.daemon import CellsDaemon
from cells.db import Database
from cells.iso import build_inputs_tar_with_outputs
from cells.paths import CellsPaths
from cells.schema import HostConfig, JobManifest, ValidationError, parse_job_toml


def _make_exe(path: Path, body: str) -> None:
    path.write_text(body, encoding="utf-8")
    path.chmod(0o755)


def _make_tar_bytes(files: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        for name, data in files.items():
            ti = tarfile.TarInfo(name)
            ti.size = len(data)
            tf.addfile(ti, io.BytesIO(data))
    return buf.getvalue()


class FakeContainerTransport:
    def __init__(self, paths: CellsPaths):
        self.paths = paths
        self.probes: dict[str, dict[str, Any]] = {}
        self.launched: list[dict[str, Any]] = []
        self.runner_states: dict[str, str] = {}
        self.logs: dict[str, bytes] = {}
        self.outputs: dict[str, dict[str, bytes]] = {}
        self.pub_archives: dict[str, bytes] = {}

    def probe(self, host: HostConfig) -> dict[str, Any]:
        return dict(self.probes[host.name])

    def stage_and_launch(self, host: HostConfig, job_id: str, manifest: JobManifest, **kw) -> str:
        self.launched.append({"host": host.name, "job_id": job_id, "manifest": manifest, **kw})
        self.probes[host.name].setdefault("units", {})[f"cells-job-{job_id}.service"] = {
            "active_state": "active",
            "sub_state": "running",
            "memory_current_mb": 128.0,
        }
        return f"cells-job-{job_id}"

    def sync_logs(self, host: HostConfig, job_id: str) -> None:
        if job_id in self.logs:
            st = self.paths.job_store(job_id)
            st.mkdir(parents=True, exist_ok=True)
            (st / "job.log").write_bytes(self.logs[job_id])

    def read_runner_state(self, host: HostConfig, job_id: str) -> str | None:
        return self.runner_states.get(job_id)

    def collect_outputs(self, host: HostConfig, job_id: str) -> list[str]:
        out_dir = self.paths.job_outputs(job_id)
        out_dir.mkdir(parents=True, exist_ok=True)
        out = []
        for rel, data in self.outputs.get(job_id, {}).items():
            p = out_dir / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(data)
            out.append(rel)
        return out

    def pull_overlay(self, host: HostConfig, job_id: str, dest: Path, *, filename: str = "disk.qcow2") -> Path:
        dest.write_bytes(self.pub_archives[job_id])
        return dest

    def cancel_unit(self, host: HostConfig, job_id: str) -> None:
        self.probes[host.name].get("units", {}).pop(f"cells-job-{job_id}.service", None)

    def cleanup_run(self, host: HostConfig, job_id: str) -> None:
        pass


class TestCellsContainer(unittest.TestCase):
    def test_container_manifest_validation_and_podman_argv(self):
        raw = """
[job]
id = "pkg-fedora45"
project = "example"

[resources]
vcpus = 2
memory_mb = 3072
disk_gb = 4

[requirements]
runtime = "container"

[image]
from = "oci:docker.io/library/fedora:45"

[container]
command = ["/bin/bash", "/run/job/inputs/run.sh"]
env = { FAMILY = "fedora", V1 = "4.0.0" }

[outputs]
enabled = true
"""
        m = parse_job_toml(raw)
        self.assertEqual(m.runtime, "container")
        self.assertEqual(m.need, ["podman"])
        self.assertEqual(m.network, "none")
        self.assertEqual(m.container_workdir, "/work")
        self.assertEqual(m.container_env, {"FAMILY": "fedora", "V1": "4.0.0"})
        self.assertEqual(m.referenced_files(), [])

        # Reject invalid container manifests
        bad_cases = [
            # missing command
            '[requirements]\nruntime="container"\n[image]\nfrom="oci:fedora:45"\n[container]\n',
            # [vm] section on container runtime
            '[requirements]\nruntime="container"\n[image]\nfrom="oci:fedora:45"\n[vm]\nnetwork="none"\n[container]\ncommand=["/bin/true"]\n',
            # [container] section on vm runtime
            '[requirements]\nruntime="vm"\n[image]\nfrom="cache:x"\n[container]\ncommand=["/bin/true"]\n',
            # oci: on vm runtime
            '[requirements]\nruntime="vm"\n[image]\nfrom="oci:fedora:45"\n',
            # invalid oci ref
            '[requirements]\nruntime="container"\n[image]\nfrom="oci:--evil"\n[container]\ncommand=["/bin/true"]\n',
            # invalid env key
            '[requirements]\nruntime="container"\n[image]\nfrom="oci:fedora:45"\n[container]\ncommand=["/bin/true"]\nenv={"1BAD"="x"}\n',
            # invalid workdir
            '[requirements]\nruntime="container"\n[image]\nfrom="oci:fedora:45"\n[container]\ncommand=["/bin/true"]\nworkdir="relative"\n',
        ]
        for b in bad_cases:
            with self.assertRaises(ValidationError, msg=b):
                parse_job_toml(b)

        cmd = rr.build_podman_cmd(
            name="cells-job-c1",
            storage_root="/spool/containers/storage",
            runroot="/run/user/951/cells-containers",
            image_ref="docker.io/library/fedora:45",
            command=["/bin/true"],
            work_host_dir="/r/work",
            inputs_host_dir="/r/inputs",
            artifacts_host_dir="/r/artifacts",
            env={"FAMILY": "fedora"},
            network="none",
        )
        self.assertIn("--cgroups=disabled", cmd)
        self.assertIn("--network=none", cmd)
        self.assertIn("--rm", cmd)
        self.assertIn("/r/inputs:/run/job/inputs:ro", cmd)
        self.assertIn("/r/artifacts:/job/artifacts", cmd)

        argv = rr.systemd_run_argv(
            unit="cells-job-c1",
            memory_mb=3072,
            swap_max_mb=1024,
            cpu_weight=30,
            oom_score_adj=900,
            runner_py="/r/runner.py",
            config_json="/r/runner-config.json",
            cpu_quota_pct=200,
        )
        self.assertIn("--property=CPUQuota=200%", argv)

    def test_runner_container_lifecycle_outputs_and_battery_preempt(self):
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            spool = tmp / "spool"
            mock_bin = tmp / "bin"
            mock_bin.mkdir()
            bat_flag = tmp / "bat"
            bat_flag.write_text("false")
            rm_log = tmp / "rm_calls"

            _make_exe(
                mock_bin / "busctl",
                f"""#!/usr/bin/env python3
import sys
from pathlib import Path
if "OnBattery" in sys.argv:
    print("b " + Path({str(bat_flag)!r}).read_text().strip())
""",
            )
            _make_exe(
                mock_bin / "gdbus",
                f"""#!/usr/bin/env python3
import time
from pathlib import Path
for _ in range(40):
    if Path({str(bat_flag)!r}).read_text().strip() == "true":
        print("PropertiesChanged ('org.freedesktop.UPower', {{'OnBattery': <true>}}, [])", flush=True)
        break
    time.sleep(0.05)
time.sleep(5)
""",
            )
            # Mock podman supporting image exists, rm, and run (executes argv directly or sleeps)
            _make_exe(
                mock_bin / "podman",
                f"""#!/usr/bin/env python3
import os, sys, time
from pathlib import Path
args = sys.argv[1:]
# strip --root X --runroot Y
i = 0
while i < len(args) and args[i].startswith("--"):
    i += 2
sub = args[i:]
if sub[:2] == ["image", "exists"]:
    sys.exit(0)
if sub[:1] == ["rm"]:
    with open({str(rm_log)!r}, "a") as f:
        f.write(" ".join(sub) + "\\n")
    sys.exit(0)
if sub[:1] == ["run"]:
    # find artifacts mount and inputs mount
    artifacts = None
    inputs = None
    for j, a in enumerate(sub):
        if a == "-v" and j + 1 < len(sub):
            spec = sub[j + 1]
            if spec.endswith(":/job/artifacts"):
                artifacts = Path(spec.split(":")[0])
            elif spec.endswith(":/run/job/inputs:ro"):
                inputs = Path(spec.split(":")[0])
    if "SLEEP" in sub:
        print("sleeping", flush=True)
        time.sleep(30)
        sys.exit(0)
    if "FAIL42" in sub:
        print("boom", flush=True)
        sys.exit(42)
    msg = (inputs / "hello.txt").read_text() if inputs and (inputs / "hello.txt").is_file() else "none"
    print(f"got={{msg}}", flush=True)
    if artifacts:
        (artifacts / "out.txt").write_text(f"built:{{msg}}")
    sys.exit(0)
sys.exit(0)
""",
            )

            env = os.environ.copy()
            env["PATH"] = f"{mock_bin}:{env['PATH']}"

            # 1) Normal success with inputs.tar + outputs.tar
            run1 = spool / "runs" / "c-ok"
            run1.mkdir(parents=True)
            (run1 / "inputs.tar").write_bytes(_make_tar_bytes({"hello.txt": b"world"}))
            runner, cfg = rr.write_runner_tree(
                run1,
                {
                    "job_id": "c-ok",
                    "runtime": "container",
                    "image_oci": "docker.io/library/fedora:45",
                    "container_command": ["/bin/echo", "OK"],
                    "container_workdir": "/work",
                    "container_env": {"K": "V"},
                    "inputs_tar": "inputs.tar",
                    "network": "none",
                    "outputs_enabled": True,
                    "timeout_sec": 30,
                    "stop_on_battery": False,
                },
            )
            r1 = subprocess.run([sys.executable, str(runner), str(cfg)], env=env, capture_output=True, text=True)
            self.assertEqual(r1.returncode, 0, r1.stderr)
            self.assertEqual((run1 / "runner.state").read_text().strip(), "container_exit:0")
            self.assertIn("got=world", (run1 / "job.log").read_text())
            out_dir = tmp / "extracted"
            files = rr.safe_extract_tar(run1 / "outputs.tar", out_dir)
            self.assertEqual(files, ["out.txt"])
            self.assertEqual((out_dir / "out.txt").read_text(), "built:world")

            # 2) Non-zero container exit
            run2 = spool / "runs" / "c-fail"
            runner, cfg = rr.write_runner_tree(
                run2,
                {
                    "job_id": "c-fail",
                    "runtime": "container",
                    "image_oci": "docker.io/library/fedora:45",
                    "container_command": ["FAIL42"],
                    "network": "none",
                    "outputs_enabled": False,
                    "timeout_sec": 30,
                    "stop_on_battery": False,
                },
            )
            r2 = subprocess.run([sys.executable, str(runner), str(cfg)], env=env)
            self.assertEqual(r2.returncode, 42)
            self.assertEqual((run2 / "runner.state").read_text().strip(), "container_exit:42")

            # 3) Mid-run battery preemption kills sleeping container + calls podman rm -f
            run3 = spool / "runs" / "c-bat"
            runner, cfg = rr.write_runner_tree(
                run3,
                {
                    "job_id": "c-bat",
                    "runtime": "container",
                    "image_oci": "docker.io/library/fedora:45",
                    "container_command": ["SLEEP"],
                    "network": "none",
                    "outputs_enabled": False,
                    "timeout_sec": 30,
                    "stop_on_battery": True,
                },
            )
            t0 = time.monotonic()
            p3 = subprocess.Popen([sys.executable, str(runner), str(cfg)], env=env)
            time.sleep(0.3)
            bat_flag.write_text("true")
            rc3 = p3.wait(timeout=5)
            self.assertEqual(rc3, 75)
            self.assertLess(time.monotonic() - t0, 3.0)
            self.assertEqual((run3 / "runner.state").read_text().strip(), "preempted:battery")
            self.assertIn("rm -f cells-job-c-bat", rm_log.read_text())

    def test_daemon_container_dag_oci_cache_and_blob_gc(self):
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            paths = CellsPaths(tmp / "cells")
            hosts_toml = tmp / "hosts.toml"
            hosts_toml.write_text(
                """
[[hosts]]
name = "laptop"
transport = "ssh"
ssh_host = "laptop.local"
capabilities = ["kvm", "podman"]
placement_weight = 100
max_jobs = 3
max_vcpus = 16
max_memory_mb = 24576
reserve_mem_mb = 4096
reserve_disk_gb = 20
""",
                encoding="utf-8",
            )
            transport = FakeContainerTransport(paths)
            transport.probes["laptop"] = {
                "host": "laptop",
                "reachable": True,
                "mem_available_mb": 20000,
                "load1": 0.5,
                "spool_free_gb": 100,
                "on_battery": False,
                "network_ok": True,
                "units": {},
                "cached_images": [],
            }
            daemon = CellsDaemon(paths, hosts_toml, sock=tmp / "cells.sock", transport=transport, sample_interval=0.0)
            self.addCleanup(daemon.db.close)

            # Batch: parent container publishes OCI + outputs -> child container consumes parent outputs
            parent_toml = """
[job]
id = "pkg-build"
project = "example"
[resources]
vcpus = 4
memory_mb = 4096
disk_gb = 4
[requirements]
runtime = "container"
[image]
from = "oci:docker.io/library/debian:trixie"
[container]
command = ["/bin/bash", "-c", "echo build"]
network = "internet"
[outputs]
enabled = true
[cache]
publish = "example/pkg-builder"
"""
            child_toml = """
[job]
id = "pkg-install"
project = "example"
after = ["pkg-build"]
needs_outputs = ["pkg-build"]
[resources]
vcpus = 2
memory_mb = 2048
disk_gb = 4
[requirements]
runtime = "container"
[image]
from = "cache:example/pkg-builder"
[container]
command = ["/bin/bash", "/run/job/inputs/needs/pkg-build/check.sh"]
network = "none"
"""
            ids = daemon.api.submit_batch_manifests(
                [
                    {"job_toml": parent_toml, "blobs": {}},
                    {"job_toml": child_toml, "blobs": {}},
                ]
            )
            self.assertEqual(ids, ["pkg-build", "pkg-install"])

            # Tick 1 launches parent (child waits on after)
            daemon.tick()
            daemon.wait_inflight()
            self.assertEqual(daemon.db.get_job("pkg-build")["state"], "running")
            self.assertEqual(daemon.db.get_job("pkg-install")["state"], "queued")

            # Finish parent -> collects outputs + publishes OCI archive asynchronously
            transport.probes["laptop"]["units"].pop("cells-job-pkg-build.service")
            transport.runner_states["pkg-build"] = "container_exit:0"
            transport.logs["pkg-build"] = b"built packages\n"
            transport.outputs["pkg-build"] = {"check.sh": b"#!/bin/sh\necho ok\n"}
            transport.pub_archives["pkg-build"] = _make_tar_bytes({"oci-layout": b'{"imageLayoutVersion":"1.0.0"}'})
            daemon.tick()
            daemon.wait_inflight()
            self.assertEqual(daemon.db.get_job("pkg-build")["state"], "succeeded")

            # Next tick dispatches newly satisfied child
            daemon.tick()
            daemon.wait_inflight()
            # Child is now running on laptop using cached OCI archive + merged inputs.tar!
            self.assertEqual(daemon.db.get_job("pkg-install")["state"], "running")
            child_launch = transport.launched[-1]
            self.assertEqual(child_launch["job_id"], "pkg-install")
            self.assertEqual(child_launch["image_kind"], "oci")
            self.assertEqual(len(child_launch["chain_shas"]), 1)
            self.assertTrue(image_path(paths.cache_images, child_launch["chain_shas"][0], "oci").is_file())

            # Test stale blob GC (does not delete blobs of active jobs, deletes old unpinned blobs)
            import hashlib
            stale_data = b"stale-blob"
            stale_sha = hashlib.sha256(stale_data).hexdigest()
            ingest_blob_bytes(paths, daemon.db, stale_sha, stale_data)
            removed = gc_blobs(paths, daemon.db, min_age_sec=-1.0)
            self.assertEqual(removed, [stale_sha])
            self.assertFalse(paths.blob_path(stale_sha).exists())


if __name__ == "__main__":
    unittest.main()
