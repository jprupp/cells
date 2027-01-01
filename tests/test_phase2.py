#!/usr/bin/env python3
"""Phase 2: remote_runner, D-Bus live-watch mocks, QEMU argv, ISO helpers, tar safety."""

import io
import json
import os
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from cells import remote_runner as rr
from cells.iso import build_cidata_iso, build_inputs_iso_with_outputs, make_iso


def _make_exe(path: Path, body: str) -> None:
    path.write_text(body, encoding="utf-8")
    path.chmod(0o755)


class Phase2(unittest.TestCase):
    def test_spool_systemd_and_qemu_argv(self):
        with tempfile.TemporaryDirectory() as d:
            spool = Path(d)
            rr.cachedir_tag(spool)
            tag = (spool / "CACHEDIR.TAG").read_text()
            self.assertTrue(tag.startswith("Signature: 8a477f597d28d172789f06886806bc55"))

        argv = rr.systemd_run_argv(
            unit="cells-job-t",
            memory_mb=8192,
            swap_max_mb=1024,
            cpu_weight=30,
            oom_score_adj=900,
            runner_py="/r/runner.py",
            config_json="/r/runner-config.json",
            uid_runtime="/run/user/999",
        )
        cmd = " ".join(argv)
        self.assertIn("--unit=cells-job-t", cmd)
        self.assertNotIn("--scope", cmd)
        self.assertIn("MemoryHigh=8704M", cmd)
        self.assertIn("MemoryMax=9216M", cmd)
        self.assertIn("MemorySwapMax=1024M", cmd)
        self.assertIn("CPUWeight=30", cmd)
        self.assertIn("OOMScoreAdjust=900", cmd)
        self.assertIn("OOMPolicy=kill", cmd)
        self.assertIn("ManagedOOMMemoryPressure=kill", cmd)
        self.assertIn("KillMode=control-group", cmd)
        self.assertIn("CollectMode=inactive-or-failed", cmd)
        self.assertNotIn("ConditionACPower", cmd)

        q_none = rr.build_qemu_cmd(vcpus=2, memory_mb=2048, network="none", outputs_enabled=True)
        self.assertIn("-nic", q_none)
        self.assertEqual(q_none[q_none.index("-nic") + 1], "none")
        self.assertNotIn("-no-reboot", q_none)
        self.assertTrue(any("name=job.log" in a for a in q_none))
        self.assertTrue(any("name=job.outputs" in a for a in q_none))

        q_net = rr.build_qemu_cmd(vcpus=2, memory_mb=2048, network="internet", outputs_enabled=False)
        self.assertEqual(q_net[q_net.index("-nic") + 1], "user,model=virtio-net-pci")
        self.assertFalse(any("name=job.outputs" in a for a in q_net))

    def test_sentinel_and_safe_tar(self):
        self.assertEqual(rr.parse_exit_sentinel(b"hello\nCELLS_JOB_EXIT=0\n"), 0)
        self.assertEqual(rr.parse_exit_sentinel(b"no exit", b"console\nHASKOIN_JOB_EXIT=1\n"), 1)
        self.assertIsNone(rr.parse_exit_sentinel(b"CELLS_JOB_EXIT=0 trailing text", b""))

        with tempfile.TemporaryDirectory() as d:
            dest = Path(d) / "out"
            # Empty tar is handled gracefully
            empty = Path(d) / "empty.tar"
            empty.write_bytes(b"")
            self.assertEqual(rr.safe_extract_tar(empty, dest), [])

            # Valid tar
            good = Path(d) / "good.tar"
            buf = io.BytesIO()
            with tarfile.open(fileobj=buf, mode="w") as tf:
                info = tarfile.TarInfo("sub/hello.txt")
                info.size = 5
                tf.addfile(info, io.BytesIO(b"hello"))
            good.write_bytes(buf.getvalue())
            files = rr.safe_extract_tar(good, dest)
            self.assertEqual(files, ["sub/hello.txt"])
            self.assertEqual((dest / "sub" / "hello.txt").read_text(), "hello")

            # Reject traversal, absolute path, symlink, and FIFO
            bad_entries = [
                ("../escape", tarfile.REGTYPE, None),
                ("/etc/evil", tarfile.REGTYPE, None),
                ("link", tarfile.SYMTYPE, "/etc/passwd"),
                ("pipe", tarfile.FIFOTYPE, None),
            ]
            for name, typ, linkname in bad_entries:
                bad = Path(d) / f"bad-{abs(hash(name))}.tar"
                b = io.BytesIO()
                with tarfile.open(fileobj=b, mode="w") as tf:
                    ti = tarfile.TarInfo(name)
                    ti.type = typ
                    if linkname:
                        ti.linkname = linkname
                    if typ == tarfile.REGTYPE:
                        ti.size = 1
                        tf.addfile(ti, io.BytesIO(b"x"))
                    else:
                        tf.addfile(ti)
                bad.write_bytes(b.getvalue())
                with self.assertRaises(ValueError, msg=name):
                    rr.safe_extract_tar(bad, dest)

    def test_runner_prestart_and_midrun_dbus_preemption(self):
        """Run actual RUNNER_SOURCE with mocked busctl/gdbus binaries on PATH."""
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            mock_bin = tmp / "bin"
            mock_bin.mkdir()
            state_flag = tmp / "battery_flag"
            net_flag = tmp / "net_gw"
            child_marker = tmp / "child_started"

            _make_exe(
                mock_bin / "busctl",
                f"""#!/usr/bin/env python3
import sys
from pathlib import Path
args = sys.argv[1:]
if "OnBattery" in args:
    val = Path({str(state_flag)!r}).read_text().strip()
    print(f"b {{val}}")
elif "State" in args and "PrimaryConnection" in args:
    print("u 70")
    print('o "/org/freedesktop/NetworkManager/ActiveConnection/1"')
elif "Ip4Config" in args:
    print('s "Rats"')
    print('s "uuid-1"')
    print('o "/org/freedesktop/NetworkManager/IP4Config/1"')
elif "Gateway" in args:
    gw = Path({str(net_flag)!r}).read_text().strip()
    print(f's "{{gw}}"')
    ip = "192.0.2.40" if gw == "192.0.2.1" else "10.9.9.9"
    print(f'aa{{sv}} 1 2 "address" s "{{ip}}" "prefix" u 24')
""",
            )
            _make_exe(
                mock_bin / "gdbus",
                f"""#!/usr/bin/env python3
import sys, time
from pathlib import Path
args = " ".join(sys.argv[1:])
if "UPower" in args:
    for _ in range(40):
        if Path({str(state_flag)!r}).read_text().strip() == "true":
            print("/org/freedesktop/UPower: org.freedesktop.DBus.Properties.PropertiesChanged ('org.freedesktop.UPower', {{'OnBattery': <true>}}, [])", flush=True)
            break
        time.sleep(0.05)
    time.sleep(5)
elif "NetworkManager" in args:
    for _ in range(40):
        if Path({str(net_flag)!r}).read_text().strip() != "192.0.2.1":
            print("/org/freedesktop/NetworkManager: org.freedesktop.NetworkManager.StateChanged (uint32 50,)", flush=True)
            break
        time.sleep(0.05)
    time.sleep(5)
""",
            )

            env = os.environ.copy()
            env["PATH"] = f"{mock_bin}:{env['PATH']}"

            # 1) Pre-start refusal on battery: exits 75, never launches child
            state_flag.write_text("true")
            net_flag.write_text("192.0.2.1")
            run1 = tmp / "run1"
            runner, cfg = rr.write_runner_tree(
                run1,
                {"stop_on_battery": True, "timeout_sec": 30, "boot_timeout_sec": 30},
                qemu_cmd=[sys.executable, "-c", f"from pathlib import Path; Path({str(child_marker)!r}).write_text('ran')"],
            )
            r1 = subprocess.run([sys.executable, str(runner), str(cfg)], env=env, capture_output=True, text=True)
            self.assertEqual(r1.returncode, 75)
            self.assertEqual((run1 / "runner.state").read_text().strip(), "preempted:battery")
            self.assertFalse(child_marker.exists())

            # 2) Pre-start refusal off-LAN: exits 75, never launches child
            state_flag.write_text("false")
            net_flag.write_text("10.0.0.1")
            run2 = tmp / "run2"
            runner, cfg = rr.write_runner_tree(
                run2,
                {
                    "stop_on_battery": True,
                    "allowed_gateways": ["192.0.2.1"],
                    "allowed_subnets": ["192.0.2.0/24"],
                    "timeout_sec": 30,
                    "boot_timeout_sec": 30,
                },
                qemu_cmd=[sys.executable, "-c", f"from pathlib import Path; Path({str(child_marker)!r}).write_text('ran')"],
            )
            r2 = subprocess.run([sys.executable, str(runner), str(cfg)], env=env, capture_output=True, text=True)
            self.assertEqual(r2.returncode, 75)
            self.assertEqual((run2 / "runner.state").read_text().strip(), "preempted:off_lan")
            self.assertFalse(child_marker.exists())

            # 3) Mid-run battery flip kills 30s child within 2s
            state_flag.write_text("false")
            net_flag.write_text("192.0.2.1")
            run3 = tmp / "run3"
            runner, cfg = rr.write_runner_tree(
                run3,
                {"stop_on_battery": True, "timeout_sec": 30, "boot_timeout_sec": 30},
                qemu_cmd=[sys.executable, "-c", "import time; open('job.log','w').write('booted\\n'); time.sleep(30)"],
            )
            t0 = time.monotonic()
            p3 = subprocess.Popen([sys.executable, str(runner), str(cfg)], env=env)
            time.sleep(0.3)
            state_flag.write_text("true")
            rc3 = p3.wait(timeout=5)
            elapsed = time.monotonic() - t0
            self.assertEqual(rc3, 75)
            self.assertLess(elapsed, 3.0)
            self.assertEqual((run3 / "runner.state").read_text().strip(), "preempted:battery")

            # 4) Mid-run NetworkManager off-LAN kills 30s child within 2s
            state_flag.write_text("false")
            net_flag.write_text("192.0.2.1")
            run4 = tmp / "run4"
            runner, cfg = rr.write_runner_tree(
                run4,
                {
                    "stop_on_battery": False,
                    "allowed_gateways": ["192.0.2.1"],
                    "allowed_subnets": ["192.0.2.0/24"],
                    "timeout_sec": 30,
                    "boot_timeout_sec": 30,
                },
                qemu_cmd=[sys.executable, "-c", "import time; open('job.log','w').write('booted\\n'); time.sleep(30)"],
            )
            t0 = time.monotonic()
            p4 = subprocess.Popen([sys.executable, str(runner), str(cfg)], env=env)
            time.sleep(0.3)
            net_flag.write_text("172.16.0.1")
            rc4 = p4.wait(timeout=5)
            elapsed = time.monotonic() - t0
            self.assertEqual(rc4, 75)
            self.assertLess(elapsed, 3.0)
            self.assertEqual((run4 / "runner.state").read_text().strip(), "preempted:off_lan")

            # 5) Boot timeout kills silent child
            run5 = tmp / "run5"
            runner, cfg = rr.write_runner_tree(
                run5,
                {"stop_on_battery": False, "timeout_sec": 30, "boot_timeout_sec": 0.6},
                qemu_cmd=[sys.executable, "-c", "import time; time.sleep(30)"],
            )
            r5 = subprocess.run([sys.executable, str(runner), str(cfg)], env=env, timeout=5)
            self.assertEqual(r5.returncode, 124)
            self.assertEqual((run5 / "runner.state").read_text().strip(), "timed_out:boot")

    def test_iso_generation_and_needs_outputs_merge(self):
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            ud = tmp / "user-data.yaml"
            ud.write_text("#cloud-config\n")
            seed = build_cidata_iso(ud, "job-xyz", tmp / "seed.iso")
            self.assertTrue(seed.is_file())
            meta = subprocess.run(["isoinfo", "-R", "-x", "/meta-data", "-i", str(seed)], check=True, capture_output=True, text=True).stdout
            self.assertIn("instance-id: cells-job-xyz", meta)

            base_dir = tmp / "base_inputs"
            base_dir.mkdir()
            (base_dir / "run.sh").write_text("#!/bin/sh\necho hi\n")
            base_iso = make_iso(base_dir, tmp / "base.iso", "JOB_INPUTS")

            parent_out = tmp / "p_out"
            parent_out.mkdir()
            (parent_out / "artifact.bin").write_bytes(b"PAYLOAD123")

            merged = build_inputs_iso_with_outputs(base_iso, {"parent-1": parent_out}, tmp / "merged.iso")
            got_run = subprocess.run(["isoinfo", "-R", "-x", "/run.sh", "-i", str(merged)], check=True, capture_output=True, text=True).stdout
            got_art = subprocess.run(["isoinfo", "-R", "-x", "/needs/parent-1/artifact.bin", "-i", str(merged)], check=True, capture_output=True).stdout
            self.assertIn("echo hi", got_run)
            self.assertEqual(got_art, b"PAYLOAD123")

    def test_dbus_network_matches_secondary_vpn_active_connection(self):
        from unittest import mock

        responses = {
            ("org.freedesktop.NetworkManager", "/org/freedesktop/NetworkManager", "org.freedesktop.NetworkManager", "State", "PrimaryConnection", "ActiveConnections"): [
                "u 70",
                'o "/org/freedesktop/NetworkManager/ActiveConnection/2"',
                'ao 2 "/org/freedesktop/NetworkManager/ActiveConnection/2" "/org/freedesktop/NetworkManager/ActiveConnection/5"',
            ],
            ("org.freedesktop.NetworkManager", "/org/freedesktop/NetworkManager/ActiveConnection/2", "org.freedesktop.NetworkManager.Connection.Active", "Id", "Uuid", "Ip4Config"): [
                's "HomeWiFi"',
                's "uuid-wifi"',
                'o "/org/freedesktop/NetworkManager/IP4Config/2"',
            ],
            ("org.freedesktop.NetworkManager", "/org/freedesktop/NetworkManager/IP4Config/2", "org.freedesktop.NetworkManager.IP4Config", "Gateway", "AddressData"): [
                's "192.0.2.1"',
                'aa{sv} 1 2 "address" s "192.0.2.40" "prefix" u 24',
            ],
            ("org.freedesktop.NetworkManager", "/org/freedesktop/NetworkManager/ActiveConnection/5", "org.freedesktop.NetworkManager.Connection.Active", "Id", "Uuid", "Ip4Config"): [
                's "wg0"',
                's "uuid-wg0"',
                'o "/org/freedesktop/NetworkManager/IP4Config/5"',
            ],
            ("org.freedesktop.NetworkManager", "/org/freedesktop/NetworkManager/IP4Config/5", "org.freedesktop.NetworkManager.IP4Config", "Gateway", "AddressData"): [
                's ""',
                'aa{sv} 1 2 "address" s "198.51.100.3" "prefix" u 32',
            ],
        }
        with mock.patch.object(rr, "_busctl_get", side_effect=lambda *a: responses.get(a)):
            info = rr.dbus_network_info()
            self.assertEqual(info["gateway"], "192.0.2.1")
            self.assertIn("192.0.2.40", info["ipv4"])
            self.assertIn("198.51.100.3", info["ipv4"])
            self.assertIn("wg0", info["connection_ids"])
            self.assertTrue(rr.dbus_network_ok({"allowed_subnets": ["198.51.100.0/24"]}, info))
            self.assertTrue(rr.dbus_network_ok({"allowed_connections": ["wg0"]}, info))
            self.assertFalse(rr.dbus_network_ok({"allowed_subnets": ["203.0.113.0/24"]}, info))

    def test_runner_prestart_and_midrun_low_memory_preemption(self):
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            meminfo = tmp / "meminfo"

            # 1) Pre-start low memory refuses before starting child
            meminfo.write_text("MemTotal:       32768000 kB\nMemAvailable:    1048576 kB\n", encoding="utf-8")
            run1 = tmp / "mem1"
            runner, cfg = rr.write_runner_tree(
                run1,
                {
                    "job_id": "mem-pre",
                    "stop_on_battery": False,
                    "preempt_below_mem_mb": 3072,
                    "meminfo_path": str(meminfo),
                    "mem_poll_sec": 0.05,
                    "timeout_sec": 30,
                    "boot_timeout_sec": 30,
                },
                qemu_cmd=[sys.executable, "-c", "import time; time.sleep(10)"],
            )
            r1 = subprocess.run([sys.executable, str(runner), str(cfg)], timeout=5)
            self.assertEqual(r1.returncode, 75)
            self.assertEqual((run1 / "runner.state").read_text().strip(), "preempted:low_memory")

            # 2) Mid-run drop below threshold kills running child cleanly with preempted:low_memory
            meminfo.write_text("MemTotal:       32768000 kB\nMemAvailable:    8388608 kB\n", encoding="utf-8")
            run2 = tmp / "mem2"
            runner, cfg = rr.write_runner_tree(
                run2,
                {
                    "job_id": "mem-mid",
                    "stop_on_battery": False,
                    "preempt_below_mem_mb": 3072,
                    "meminfo_path": str(meminfo),
                    "mem_poll_sec": 0.05,
                    "timeout_sec": 30,
                    "boot_timeout_sec": 30,
                },
                qemu_cmd=[sys.executable, "-c", "import time; open('job.log','w').write('booted\\n'); time.sleep(30)"],
            )
            t0 = time.monotonic()
            p2 = subprocess.Popen([sys.executable, str(runner), str(cfg)])
            time.sleep(0.25)
            meminfo.write_text("MemTotal:       32768000 kB\nMemAvailable:    2097152 kB\n", encoding="utf-8")
            rc2 = p2.wait(timeout=5)
            self.assertEqual(rc2, 75)
            self.assertLess(time.monotonic() - t0, 3.0)
            self.assertEqual((run2 / "runner.state").read_text().strip(), "preempted:low_memory")


if __name__ == "__main__":
    unittest.main()
