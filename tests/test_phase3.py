#!/usr/bin/env python3
"""Phase 3: scheduler admission math, scoring, daemon lifecycle, preemption, cancel & reconcile."""

import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from cells.cli import _ssh_cmd
from cells.cache import import_image
from cells.daemon import CellsDaemon
from cells.db import Database
from cells.paths import CellsPaths
from cells.schema import HostConfig, JobManifest
from cells.scheduler import (
    ActiveJob,
    admit_job,
    effective_mem_available,
    handle_preemption,
    pick_host_with_vcpus,
    score_host,
)


def _host(name: str = "desktop", **overrides: Any) -> HostConfig:
    base = dict(
        name=name,
        transport="ssh",
        ssh_host=name,
        user="cells",
        spool="~/.cache/cells",
        capabilities=["kvm"],
        placement_weight=60,
        max_jobs=2,
        max_vcpus=16,
        max_memory_mb=16384,
        reserve_mem_mb=4096,
        reserve_disk_gb=40,
        avoid_production_ok=True,
        stop_on_battery=False,
        allowed_gateways=[],
        allowed_subnets=[],
        allowed_connections=[],
        cgroup_cpu_weight=30,
        cgroup_swap_max_mb=1024,
        oom_score_adj=900,
    )
    base.update(overrides)
    return HostConfig(**base)


def _job(mem: int = 8192, **overrides: Any) -> JobManifest:
    base = dict(
        id="j",
        project="t",
        priority=50,
        timeout_sec=3600,
        boot_timeout_sec=300,
        max_preemptions=3,
        after=[],
        needs_outputs=[],
        vcpus=4,
        memory_mb=mem,
        disk_gb=8,
        runtime="vm",
        need=["kvm"],
        avoid_production=True,
        image_from="cache:test/base",
        seed_iso=None,
        user_data=None,
        inputs_iso=None,
        network="none",
        firmware="bios",
        outputs_enabled=False,
        cache_publish=None,
        keep_layers=True,
        raw={},
    )
    base.update(overrides)
    return JobManifest(**base)


class FakeTransport:
    """In-memory WorkerTransport for deterministic daemon lifecycle testing."""

    def __init__(self, paths: CellsPaths):
        self.paths = paths
        self.probes: dict[str, dict[str, Any]] = {}
        self.probe_calls: list[str] = []
        self.launched: list[tuple[str, str]] = []
        self.launched_vcpus: dict[str, int | None] = {}
        self.canceled: list[tuple[str, str]] = []
        self.cleaned: list[tuple[str, str]] = []
        self.runner_states: dict[str, str | None] = {}
        self.logs: dict[str, bytes] = {}
        self.outputs: dict[str, dict[str, bytes]] = {}

    def probe(self, host: HostConfig) -> dict[str, Any]:
        self.probe_calls.append(host.name)
        return dict(self.probes.get(host.name, {"host": host.name, "reachable": False, "unreachable": True}))

    def stage_and_launch(self, host: HostConfig, job_id: str, manifest: JobManifest, **kw) -> str:
        self.launched.append((host.name, job_id))
        self.launched_vcpus[job_id] = kw.get("vcpus_override")
        units = self.probes[host.name].setdefault("units", {})
        units[f"cells-job-{job_id}.service"] = {"active_state": "active", "sub_state": "running", "memory_current_mb": 200.0}
        return f"cells-job-{job_id}"

    def sync_logs(self, host: HostConfig, job_id: str) -> None:
        if job_id in self.logs:
            store = self.paths.job_store(job_id)
            store.mkdir(parents=True, exist_ok=True)
            (store / "job.log").write_bytes(self.logs[job_id])

    def read_runner_state(self, host: HostConfig, job_id: str) -> str | None:
        return self.runner_states.get(job_id)

    def collect_outputs(self, host: HostConfig, job_id: str) -> list[str]:
        out_dir = self.paths.job_outputs(job_id)
        out_dir.mkdir(parents=True, exist_ok=True)
        files = []
        for rel, data in self.outputs.get(job_id, {}).items():
            p = out_dir / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(data)
            files.append(rel)
        return files

    def cancel_unit(self, host: HostConfig, job_id: str) -> None:
        self.canceled.append((host.name, job_id))
        units = self.probes.get(host.name, {}).get("units") or {}
        units.pop(f"cells-job-{job_id}.service", None)

    def cleanup_run(self, host: HostConfig, job_id: str) -> None:
        self.cleaned.append((host.name, job_id))


class Phase3(unittest.TestCase):
    def test_admission_math_and_all_gates(self):
        h = _host()
        probe = {"reachable": True, "mem_available_mb": 18000, "spool_free_gb": 100, "on_battery": False, "network_ok": True}
        j = _job(8192)
        self.assertEqual(admit_job(h, probe, [], j, paused=False), (True, "ok"))

        # Second 8 GiB VM right after first (only 200 MiB RSS faulted so far) -> unfaulted=7992, eff=10008 < 8192+4096
        active = [ActiveJob("a", 4, 8192, 200)]
        self.assertEqual(effective_mem_available(18000, active), 10008.0)
        ok2, reason = admit_job(h, probe, active, j, paused=False)
        self.assertFalse(ok2)
        self.assertEqual(reason, "mem_available")

        # Other gates
        self.assertEqual(admit_job(h, probe, [], j, paused=True)[1], "paused")
        self.assertEqual(admit_job(h, {"reachable": False}, [], j, paused=False)[1], "unreachable")
        self.assertEqual(admit_job(h, probe, [], _job(need=["gpu"]), paused=False)[1], "missing_capability:gpu")
        self.assertEqual(admit_job(_host(avoid_production_ok=False), probe, [], j, paused=False)[1], "avoid_production")
        self.assertEqual(admit_job(_host(stop_on_battery=True), {**probe, "on_battery": True}, [], j, paused=False)[1], "on_battery")
        self.assertEqual(admit_job(_host(allowed_gateways=["192.0.2.1"]), {**probe, "network_ok": False}, [], j, paused=False)[1], "network")
        self.assertEqual(admit_job(h, {**probe, "spool_free_gb": 45}, [], _job(disk_gb=10), paused=False)[1], "disk")

    def test_score_host_direction(self):
        h = _host(placement_weight=50)
        low_load_high_mem = {"mem_available_mb": 20000, "load1": 0.5}
        high_load_low_mem = {"mem_available_mb": 8000, "load1": 8.0}
        s_good = score_host(h, low_load_high_mem, [], cache_hit=False)
        s_bad = score_host(h, high_load_low_mem, [], cache_hit=False)
        self.assertGreater(s_good, s_bad)
        s_warm = score_host(h, low_load_high_mem, [], cache_hit=True)
        self.assertGreater(s_warm, s_good)

    def test_score_host_prefers_cpu_psi_over_load1(self):
        from cells.worker import _cpu_pressure_avg60

        h = _host(placement_weight=50)
        # High load1 (e.g. I/O wait) but low CPU PSI should beat low load1 with high CPU PSI.
        io_wait_host = {"mem_available_mb": 20000, "load1": 12.0, "cpu_pressure_avg60": 2.0}
        cpu_starved_host = {"mem_available_mb": 20000, "load1": 1.0, "cpu_pressure_avg60": 80.0}
        self.assertGreater(
            score_host(h, io_wait_host, [], cache_hit=False),
            score_host(h, cpu_starved_host, [], cache_hit=False),
        )
        # Penalty is capped at 30.0 (same cap as load1).
        self.assertEqual(
            score_host(h, {"mem_available_mb": 20000, "cpu_pressure_avg60": 100.0}, [], cache_hit=False),
            score_host(h, {"mem_available_mb": 20000, "cpu_pressure_avg60": 200.0}, [], cache_hit=False),
        )
        # Explicit None falls back to load1.
        self.assertEqual(
            score_host(h, {"mem_available_mb": 20000, "load1": 4.0, "cpu_pressure_avg60": None}, [], cache_hit=False),
            score_host(h, {"mem_available_mb": 20000, "load1": 4.0}, [], cache_hit=False),
        )
        # Parser test.
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "cpu"
            p.write_text(
                "some avg10=1.50 avg60=3.25 avg300=4.00 total=123456\n"
                "full avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
                encoding="utf-8",
            )
            self.assertEqual(_cpu_pressure_avg60(str(p)), 3.25)
            self.assertIsNone(_cpu_pressure_avg60(str(Path(d) / "missing")))

    def test_preemption_clears_host_and_enforces_limit(self):
        with tempfile.TemporaryDirectory() as d:
            db = Database(CellsPaths(Path(d)))
            db.insert_job(_job(max_preemptions=2), job_id="p1")
            db.update_job_state("p1", "running", host="laptop")
            self.assertEqual(db.get_job("p1")["host"], "laptop")

            self.assertEqual(handle_preemption(db, "p1", _job(max_preemptions=2), "preempted:battery"), "queued")
            self.assertIsNone(db.get_job("p1")["host"])
            self.assertEqual(handle_preemption(db, "p1", _job(max_preemptions=2), "preempted:battery"), "queued")
            self.assertEqual(handle_preemption(db, "p1", _job(max_preemptions=2), "preempted:battery"), "failed")
            self.assertEqual(db.get_job("p1")["reason"], "preemption_limit")

    def test_daemon_tick_preemption_requeue_and_reconcile(self):
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            paths = CellsPaths(tmp / "cells")
            hosts_toml = tmp / "hosts.toml"
            hosts_toml.write_text(
                """
[[hosts]]
name = "laptop"
transport = "ssh"
ssh_host = "laptop"
placement_weight = 100
max_jobs = 2
max_vcpus = 16
max_memory_mb = 24576
reserve_mem_mb = 4096
reserve_disk_gb = 20
stop_on_battery = true

[[hosts]]
name = "desktop"
transport = "ssh"
ssh_host = "desktop"
placement_weight = 60
max_jobs = 2
max_vcpus = 16
max_memory_mb = 24576
reserve_mem_mb = 4096
reserve_disk_gb = 20
""",
                encoding="utf-8",
            )
            transport = FakeTransport(paths)
            transport.probes["laptop"] = {
                "host": "laptop",
                "reachable": True,
                "mem_available_mb": 20000,
                "load1": 0.4,
                "spool_free_gb": 100,
                "on_battery": False,
                "network_ok": True,
                "units": {},
                "cached_images": [],
            }
            transport.probes["desktop"] = {
                "host": "desktop",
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

            # 1) Empty queue -> ZERO probes (no idle wakeups)
            daemon.tick()
            self.assertEqual(transport.probe_calls, [])

            # Seed dummy base image in cache
            dummy_img = tmp / "base.qcow2"
            dummy_img.write_bytes(b"fake-qcow2")
            import_image(paths, daemon.db, "test/base", dummy_img)

            # Submit job -> placed on laptop (higher weight)
            jid = daemon.api.submit_manifest(
                '[job]\nid = "job-1"\nproject = "t"\n[resources]\nvcpus = 2\nmemory_mb = 2048\ndisk_gb = 8\n[image]\nfrom = "cache:test/base"\n[outputs]\nenabled = true\n',
                {},
            )
            daemon.tick()
            daemon.wait_inflight()
            self.assertEqual(daemon.db.get_job(jid)["state"], "running")
            self.assertEqual(daemon.db.get_job(jid)["host"], "laptop")
            self.assertGreaterEqual(len(daemon.db.worker_samples("laptop")), 1)

            # Simulate laptop battery preemption -> requeued and placed onto desktop on next tick
            transport.probes["laptop"]["units"].pop(f"cells-job-{jid}.service")
            transport.probes["laptop"]["on_battery"] = True
            transport.runner_states[jid] = "preempted:battery"
            daemon.tick()
            daemon.wait_inflight()
            daemon.tick()
            daemon.wait_inflight()
            self.assertEqual(daemon.db.get_job(jid)["preemptions"], 1)
            self.assertEqual(daemon.db.get_job(jid)["state"], "running")
            self.assertEqual(daemon.db.get_job(jid)["host"], "desktop")

            # Simulate daemon restart while job is still running on desktop
            daemon2 = CellsDaemon(paths, hosts_toml, sock=tmp / "cells2.sock", transport=transport, sample_interval=0.0)
            daemon2.reconcile()
            daemon2.wait_inflight()
            self.assertEqual(daemon2.db.get_job(jid)["state"], "running")
            self.assertEqual(daemon2.db.get_job(jid)["host"], "desktop")

            # Job finishes cleanly with exit 0 + output
            transport.probes["desktop"]["units"].pop(f"cells-job-{jid}.service")
            transport.runner_states[jid] = "qemu_exit:0"
            transport.logs[jid] = b"running test...\nCELLS_JOB_EXIT=0\n"
            transport.outputs[jid] = {"result.txt": b"PASS"}
            daemon2.tick()
            daemon2.wait_inflight()
            final = daemon2.db.get_job(jid)
            self.assertEqual(final["state"], "succeeded")
            self.assertEqual(final["exit_code"], 0)
            self.assertEqual((paths.job_outputs(jid) / "result.txt").read_text(), "PASS")

    def test_avoid_production_prefer_and_min_vcpus_fallback(self):
        with tempfile.TemporaryDirectory() as d:
            db = Database(CellsPaths(Path(d)))
            laptop = _host("laptop", placement_weight=100, max_jobs=1, max_vcpus=8, avoid_production_ok=True)
            desktop = _host("desktop", placement_weight=60, max_jobs=1, max_vcpus=8, avoid_production_ok=True)
            hub = _host("hub", placement_weight=10, max_jobs=1, max_vcpus=2, max_memory_mb=12288, avoid_production_ok=False)
            hosts = [laptop, desktop, hub]
            up_probe = {"reachable": True, "mem_available_mb": 24000, "load1": 0.5, "spool_free_gb": 200, "on_battery": False, "network_ok": True}
            down_probe = {"reachable": False, "unreachable": True}

            j_pref = _job(mem=4096, vcpus=4, min_vcpus=2, avoid_production="prefer")
            j_strict = _job(mem=4096, vcpus=4, min_vcpus=2, avoid_production=True)

            # 1) laptop online and free -> picks laptop with full 4 vCPUs
            choice = pick_host_with_vcpus(hosts, db, {"laptop": up_probe, "desktop": up_probe, "hub": up_probe}, j_pref, {})
            self.assertIsNotNone(choice)
            self.assertEqual((choice[0].name, choice[1]), ("laptop", 4))

            # 2) laptop + desktop online but busy (max_jobs full) -> avoid_production="prefer" must NOT spill onto hub
            busy = {"laptop": [ActiveJob("a", 4, 4096, 1000)], "desktop": [ActiveJob("b", 4, 4096, 1000)]}
            choice_busy = pick_host_with_vcpus(hosts, db, {"laptop": up_probe, "desktop": up_probe, "hub": up_probe}, j_pref, busy)
            self.assertIsNone(choice_busy)

            # 3) laptop + desktop both unreachable -> avoid_production="prefer" falls back to hub and clamps to 2 vCPUs
            choice_fb = pick_host_with_vcpus(hosts, db, {"laptop": down_probe, "desktop": down_probe, "hub": up_probe}, j_pref, {})
            self.assertIsNotNone(choice_fb)
            self.assertEqual((choice_fb[0].name, choice_fb[1]), ("hub", 2))

            # 4) avoid_production=True NEVER uses hub even when non-prod hosts are offline
            choice_strict = pick_host_with_vcpus(hosts, db, {"laptop": down_probe, "desktop": down_probe, "hub": up_probe}, j_strict, {})
            self.assertIsNone(choice_strict)

            # 5) min_vcpus > hub.max_vcpus still rejected on hub
            j_need4 = _job(mem=4096, vcpus=4, min_vcpus=4, avoid_production="prefer")
            self.assertIsNone(
                pick_host_with_vcpus(hosts, db, {"laptop": down_probe, "desktop": down_probe, "hub": up_probe}, j_need4, {})
            )

    def test_daemon_passes_clamped_vcpus_to_worker(self):
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            paths = CellsPaths(tmp / "cells")
            hosts_toml = tmp / "hosts.toml"
            hosts_toml.write_text(
                """
[[hosts]]
name = "laptop"
transport = "ssh"
ssh_host = "laptop"
placement_weight = 100
max_jobs = 1
max_vcpus = 8
max_memory_mb = 24576
reserve_mem_mb = 4096
reserve_disk_gb = 20

[[hosts]]
name = "hub"
transport = "local"
placement_weight = 10
max_jobs = 1
max_vcpus = 2
max_memory_mb = 12288
reserve_mem_mb = 4096
reserve_disk_gb = 20
avoid_production_ok = false
""",
                encoding="utf-8",
            )
            transport = FakeTransport(paths)
            transport.probes["laptop"] = {"host": "laptop", "reachable": False, "unreachable": True}
            transport.probes["hub"] = {
                "host": "hub",
                "reachable": True,
                "mem_available_mb": 20000,
                "load1": 0.2,
                "spool_free_gb": 200,
                "on_battery": False,
                "network_ok": True,
                "units": {},
                "cached_images": [],
            }
            daemon = CellsDaemon(paths, hosts_toml, sock=tmp / "cells.sock", transport=transport, sample_interval=0.0)
            dummy_img = tmp / "base.qcow2"
            dummy_img.write_bytes(b"fake-qcow2")
            import_image(paths, daemon.db, "test/base", dummy_img)

            jid = daemon.api.submit_manifest(
                '[job]\nid = "fb-1"\nproject = "t"\n[resources]\nvcpus = 4\nmin_vcpus = 2\nmemory_mb = 4096\ndisk_gb = 8\n'
                '[requirements]\navoid_production = "prefer"\n[image]\nfrom = "cache:test/base"\n',
                {},
            )
            daemon.tick()
            daemon.wait_inflight()
            self.assertEqual(daemon.db.get_job(jid)["state"], "running")
            self.assertEqual(daemon.db.get_job(jid)["host"], "hub")
            self.assertEqual(transport.launched_vcpus[jid], 2)

    def test_async_staging_never_blocks_reaping_or_other_workers(self):
        import threading
        import time

        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            paths = CellsPaths(tmp / "cells")
            hosts_toml = tmp / "hosts.toml"
            hosts_toml.write_text(
                """
[[hosts]]
name = "laptop"
transport = "ssh"
ssh_host = "laptop"
placement_weight = 100
max_jobs = 1
max_vcpus = 8
max_memory_mb = 24576
reserve_mem_mb = 4096
reserve_disk_gb = 20

[[hosts]]
name = "desktop"
transport = "ssh"
ssh_host = "desktop"
placement_weight = 60
max_jobs = 1
max_vcpus = 8
max_memory_mb = 24576
reserve_mem_mb = 4096
reserve_disk_gb = 20
""",
                encoding="utf-8",
            )
            stage_entered = threading.Event()
            stage_release = threading.Event()

            class GatedTransport(FakeTransport):
                def stage_and_launch(self, host, job_id, manifest, **kw):
                    if job_id == "slow-stage":
                        stage_entered.set()
                        stage_release.wait(timeout=5.0)
                    return super().stage_and_launch(host, job_id, manifest, **kw)

            transport = GatedTransport(paths)
            for h in ("laptop", "desktop"):
                transport.probes[h] = {
                    "host": h,
                    "reachable": True,
                    "mem_available_mb": 20000,
                    "load1": 0.3,
                    "spool_free_gb": 100,
                    "on_battery": False,
                    "network_ok": True,
                    "units": {},
                    "cached_images": [],
                }
            daemon = CellsDaemon(paths, hosts_toml, sock=tmp / "cells.sock", transport=transport, sample_interval=0.0)
            dummy_img = tmp / "base.qcow2"
            dummy_img.write_bytes(b"fake-qcow2")
            import_image(paths, daemon.db, "test/base", dummy_img)

            # Submit slow-stage (goes to laptop) and fast-1 (goes to desktop)
            for jid in ("slow-stage", "fast-1"):
                daemon.api.submit_manifest(
                    f'[job]\nid = "{jid}"\nproject = "t"\n[resources]\nvcpus = 2\nmemory_mb = 2048\ndisk_gb = 8\n[image]\nfrom = "cache:test/base"\n',
                    {},
                )
            t0 = time.monotonic()
            daemon.tick()
            self.assertLess(time.monotonic() - t0, 1.0)
            self.assertTrue(stage_entered.wait(timeout=2.0))

            # Wait briefly for fast-1 to reach running on desktop while slow-stage is STILL blocked
            deadline = time.monotonic() + 2.0
            while daemon.db.get_job("fast-1")["state"] != "running" and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertEqual(daemon.db.get_job("slow-stage")["state"], "staging")
            self.assertEqual(daemon.db.get_job("fast-1")["state"], "running")

            # Finish fast-1 on desktop and submit fast-2 while slow-stage is STILL blocked on laptop
            transport.probes["desktop"]["units"].pop("cells-job-fast-1.service")
            transport.runner_states["fast-1"] = "qemu_exit:0"
            transport.logs["fast-1"] = b"CELLS_JOB_EXIT=0\n"
            daemon.api.submit_manifest(
                '[job]\nid = "fast-2"\nproject = "t"\n[resources]\nvcpus = 2\nmemory_mb = 2048\ndisk_gb = 8\n[image]\nfrom = "cache:test/base"\n',
                {},
            )
            t1 = time.monotonic()
            daemon.tick()
            self.assertLess(time.monotonic() - t1, 1.0)

            # fast-1 must be reaped AND fast-2 launched on desktop without waiting for slow-stage!
            deadline = time.monotonic() + 2.0
            while (
                daemon.db.get_job("fast-1")["state"] != "succeeded"
                or daemon.db.get_job("fast-2")["state"] != "running"
            ) and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertEqual(daemon.db.get_job("fast-1")["state"], "succeeded")
            self.assertEqual(daemon.db.get_job("fast-2")["state"], "running")
            self.assertEqual(daemon.db.get_job("fast-2")["host"], "desktop")
            self.assertEqual(daemon.db.get_job("slow-stage")["state"], "staging")

            # Release slow-stage and verify it transitions cleanly to running
            stage_release.set()
            daemon.wait_inflight()
            self.assertEqual(daemon.db.get_job("slow-stage")["state"], "running")

    def test_cancel_during_inflight_staging_aborts_remote_unit(self):
        import threading

        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            paths = CellsPaths(tmp / "cells")
            hosts_toml = tmp / "hosts.toml"
            hosts_toml.write_text(
                """
[[hosts]]
name = "laptop"
transport = "ssh"
ssh_host = "laptop"
placement_weight = 100
max_jobs = 1
max_vcpus = 8
max_memory_mb = 24576
reserve_mem_mb = 4096
reserve_disk_gb = 20
""",
                encoding="utf-8",
            )
            entered = threading.Event()
            release = threading.Event()

            class GatedTransport(FakeTransport):
                def stage_and_launch(self, host, job_id, manifest, **kw):
                    entered.set()
                    release.wait(timeout=5.0)
                    return super().stage_and_launch(host, job_id, manifest, **kw)

            transport = GatedTransport(paths)
            transport.probes["laptop"] = {
                "host": "laptop",
                "reachable": True,
                "mem_available_mb": 20000,
                "load1": 0.3,
                "spool_free_gb": 100,
                "on_battery": False,
                "network_ok": True,
                "units": {},
                "cached_images": [],
            }
            daemon = CellsDaemon(paths, hosts_toml, sock=tmp / "cells.sock", transport=transport, sample_interval=0.0)
            dummy_img = tmp / "base.qcow2"
            dummy_img.write_bytes(b"fake-qcow2")
            import_image(paths, daemon.db, "test/base", dummy_img)

            daemon.api.submit_manifest(
                '[job]\nid = "cancel-me"\nproject = "t"\n[resources]\nvcpus = 2\nmemory_mb = 2048\ndisk_gb = 8\n[image]\nfrom = "cache:test/base"\n',
                {},
            )
            daemon.tick()
            self.assertTrue(entered.wait(timeout=2.0))
            daemon.cancel_active_job("cancel-me")
            self.assertEqual(daemon.db.get_job("cancel-me")["state"], "canceled")
            release.set()
            daemon.wait_inflight()
            self.assertEqual(daemon.db.get_job("cancel-me")["state"], "canceled")
            self.assertIn(("laptop", "cancel-me"), transport.canceled)
            self.assertIn(("laptop", "cancel-me"), transport.cleaned)

    def test_stale_probe_never_reaps_just_launched_or_just_collected_job(self):
        import threading

        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            paths = CellsPaths(tmp / "cells")
            hosts_toml = tmp / "hosts.toml"
            hosts_toml.write_text(
                """
[[hosts]]
name = "laptop"
transport = "ssh"
ssh_host = "laptop"
placement_weight = 100
max_jobs = 2
max_vcpus = 8
max_memory_mb = 24576
reserve_mem_mb = 4096
reserve_disk_gb = 20
""",
                encoding="utf-8",
            )
            stage_entered = threading.Event()
            stage_release = threading.Event()
            probe_can_finish = threading.Event()
            probe_seen_stale = threading.Event()
            collect_entered = threading.Event()
            collect_release = threading.Event()
            collect_probe_done = threading.Event()

            class RaceTransport(FakeTransport):
                def __init__(self, p):
                    super().__init__(p)
                    self.stage_race = False
                    self.collect_race = False

                def probe(self, host):
                    res = super().probe(host)
                    if self.stage_race:
                        self.stage_race = False
                        # Snapshot taken BEFORE stage_and_launch adds the unit!
                        stage_release.set()
                        probe_seen_stale.set()
                        probe_can_finish.wait(timeout=5.0)
                    elif self.collect_race:
                        self.collect_race = False
                        # Snapshot taken while job is still collecting; release finalize mid-probe!
                        collect_release.set()
                        collect_probe_done.wait(timeout=5.0)
                    return res

                def stage_and_launch(self, host, job_id, manifest, **kw):
                    if job_id == "race-boot":
                        stage_entered.set()
                        stage_release.wait(timeout=5.0)
                    return super().stage_and_launch(host, job_id, manifest, **kw)

                def read_runner_state(self, host, job_id):
                    if job_id == "race-boot" and collect_entered.is_set() is False and self.runner_states.get(job_id) == "qemu_exit:0":
                        collect_entered.set()
                        collect_release.wait(timeout=5.0)
                    return super().read_runner_state(host, job_id)

            transport = RaceTransport(paths)
            transport.probes["laptop"] = {
                "host": "laptop",
                "reachable": True,
                "mem_available_mb": 20000,
                "load1": 0.3,
                "spool_free_gb": 100,
                "on_battery": False,
                "network_ok": True,
                "units": {},
                "cached_images": [],
            }
            daemon = CellsDaemon(paths, hosts_toml, sock=tmp / "cells.sock", transport=transport, sample_interval=0.0)
            dummy_img = tmp / "base.qcow2"
            dummy_img.write_bytes(b"fake-qcow2")
            import_image(paths, daemon.db, "test/base", dummy_img)

            # 1) Race A: stage_and_launch finishes AFTER tick() took a pre-launch probe snapshot
            daemon.api.submit_manifest(
                '[job]\nid = "race-boot"\nproject = "t"\n[resources]\nvcpus = 2\nmemory_mb = 2048\ndisk_gb = 8\n[image]\nfrom = "cache:test/base"\n',
                {},
            )
            daemon.tick()
            self.assertTrue(stage_entered.wait(timeout=2.0))
            transport.stage_race = True

            def _wait_launch_then_unblock():
                probe_seen_stale.wait(timeout=5.0)
                daemon.wait_inflight(timeout=5.0)
                probe_can_finish.set()

            t = threading.Thread(target=_wait_launch_then_unblock, daemon=True)
            t.start()
            daemon.tick()
            t.join(timeout=5.0)
            daemon.wait_inflight()
            # MUST still be running (NOT falsely reaped as missing_exit_sentinel!)
            self.assertEqual(daemon.db.get_job("race-boot")["state"], "running")

            # 2) Race B: _do_finalize_job marks succeeded AFTER tick() snapshotted active=[collecting]
            transport.probes["laptop"]["units"].pop("cells-job-race-boot.service")
            transport.runner_states["race-boot"] = "qemu_exit:0"
            transport.logs["race-boot"] = b"CELLS_JOB_EXIT=0\n"
            daemon.tick()
            self.assertTrue(collect_entered.wait(timeout=2.0))
            transport.collect_race = True

            def _wait_collect_then_unblock():
                collect_release.wait(timeout=5.0)
                # Wait until job reaches succeeded (and simulate cleanup removing runner.state)
                import time
                deadline = time.monotonic() + 5.0
                while daemon.db.get_job("race-boot")["state"] != "succeeded" and time.monotonic() < deadline:
                    time.sleep(0.01)
                transport.runner_states.pop("race-boot", None)
                collect_probe_done.set()

            t2 = threading.Thread(target=_wait_collect_then_unblock, daemon=True)
            t2.start()
            daemon.tick()
            t2.join(timeout=5.0)
            daemon.wait_inflight()
            # MUST remain succeeded with 0 preemptions (NOT overwritten to queued/preempted!)
            final = daemon.db.get_job("race-boot")
            self.assertEqual(final["state"], "succeeded")
            self.assertEqual(final["preemptions"], 0)

    def test_cli_ssh_cmd_uses_controlmaster_and_client_config(self):
        import os
        from unittest import mock

        with mock.patch.dict(os.environ, {"CELLS_SSH": "hub"}, clear=False):
            cmd = _ssh_cmd("cells", "--local-json")
        joined = " ".join(cmd)
        self.assertIn("ControlMaster=auto", joined)
        self.assertIn("ControlPersist=60", joined)
        self.assertIn("ControlPath=", joined)
        self.assertIn("hub", cmd)

        with tempfile.TemporaryDirectory() as d:
            cfg_dir = Path(d) / "cells"
            cfg_dir.mkdir(parents=True)
            (cfg_dir / "client.toml").write_text('ssh_host = "hub-from-cfg"\n', encoding="utf-8")
            env = {k: v for k, v in os.environ.items() if k != "CELLS_SSH"}
            env["XDG_CONFIG_HOME"] = d
            with mock.patch.dict(os.environ, env, clear=True):
                cmd2 = _ssh_cmd("cells", "--local-json")
                self.assertIn("hub-from-cfg", cmd2)

        with tempfile.TemporaryDirectory() as d:
            env = {k: v for k, v in os.environ.items() if k != "CELLS_SSH"}
            env["XDG_CONFIG_HOME"] = d
            with mock.patch.dict(os.environ, env, clear=True):
                with self.assertRaises(SystemExit):
                    _ssh_cmd("cells", "--local-json")

    def test_cli_local_get_retries_transient_daemon_restart(self):
        import os
        from unittest import mock
        from cells import cli

        attempts = {"n": 0}

        class FakeResp:
            status = 200

            def read(self):
                return b'{"state":"running"}'

        class FakeConn:
            def request(self, *_a, **_kw):
                attempts["n"] += 1
                if attempts["n"] < 3:
                    raise ConnectionResetError(104, "Connection reset by peer")

            def getresponse(self):
                return FakeResp()

            def close(self):
                pass

        with tempfile.TemporaryDirectory() as d:
            sock = Path(d) / "cells.sock"
            sock.write_text("")
            with mock.patch.dict(os.environ, {"CELLS_SOCKET": str(sock)}, clear=False):
                with mock.patch.object(cli, "_unix_conn", side_effect=[FileNotFoundError(), FakeConn(), FakeConn(), FakeConn()]):
                    with mock.patch.object(cli.time, "sleep"):
                        status, body = cli._request("GET", "/v1/jobs/demo")
                        self.assertEqual(status, 200)
                        self.assertEqual(body, {"state": "running"})
                        self.assertEqual(attempts["n"], 3)


if __name__ == "__main__":
    unittest.main()
