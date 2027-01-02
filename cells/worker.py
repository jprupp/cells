from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
from pathlib import Path
from typing import Any

from cells.cache import image_ext, image_lock, image_path, sha256_qcow2
from cells.paths import CellsPaths
from cells.remote_runner import (
    cachedir_tag,
    dbus_network_info,
    dbus_network_ok,
    dbus_on_battery,
    safe_extract_tar,
    systemd_run_argv,
    write_runner_tree,
)
from cells.schema import HostConfig, JobManifest

# Self-contained probe script run via `python3 -` on remote SSH workers (zero worker install).
REMOTE_PROBE_SCRIPT = r'''
import ipaddress, json, os, re, subprocess, sys
from pathlib import Path

cfg = json.loads(sys.argv[1])
spool_raw = cfg["spool"]
spool = Path(os.path.expanduser(spool_raw))
spool.mkdir(parents=True, exist_ok=True)
tag = spool / "CACHEDIR.TAG"
if not tag.exists():
    tag.write_text(
        "Signature: 8a477f597d28d172789f06886806bc55\n"
        "# Created by cells — ephemeral VM overlays and cached backing images.\n",
        encoding="utf-8",
    )
try:
    subprocess.run(["chattr", "+C", str(spool)], check=False, capture_output=True)
except FileNotFoundError:
    pass

mem_mb = 0.0
with open("/proc/meminfo", encoding="utf-8") as f:
    for line in f:
        if line.startswith("MemAvailable:"):
            mem_mb = float(line.split()[1]) / 1024.0
            break
with open("/proc/loadavg", encoding="utf-8") as f:
    load1 = float(f.read().split()[0])
cpu_psi_avg60 = None
try:
    with open("/proc/pressure/cpu", encoding="utf-8") as f:
        for line in f:
            if line.startswith("some "):
                for tok in line.split()[1:]:
                    if tok.startswith("avg60="):
                        cpu_psi_avg60 = round(float(tok.split("=", 1)[1]), 2)
                        break
                break
except (OSError, ValueError):
    cpu_psi_avg60 = None
st = os.statvfs(spool)
free_gb = (st.f_bavail * st.f_frsize) / (1 << 30)

def busctl_get(dest, obj, iface, *props):
    try:
        r = subprocess.run(
            ["busctl", "--system", "get-property", dest, obj, iface, *props],
            capture_output=True, text=True, timeout=5,
        )
    except Exception:
        return None
    if r.returncode != 0:
        return None
    return [line.strip() for line in r.stdout.splitlines() if line.strip()]

on_bat = False
if cfg.get("stop_on_battery"):
    lines = busctl_get("org.freedesktop.UPower", "/org/freedesktop/UPower", "org.freedesktop.UPower", "OnBattery")
    if lines:
        on_bat = lines[0].split()[-1].lower() == "true"

net_ok = True
gateway = None
ipv4 = []
gateways = cfg.get("allowed_gateways") or []
subnets = cfg.get("allowed_subnets") or []
conns = cfg.get("allowed_connections") or []
if gateways or subnets or conns:
    net_ok = False
    lines = busctl_get("org.freedesktop.NetworkManager", "/org/freedesktop/NetworkManager", "org.freedesktop.NetworkManager", "State", "PrimaryConnection", "ActiveConnections")
    if not lines or len(lines) < 2:
        lines = busctl_get("org.freedesktop.NetworkManager", "/org/freedesktop/NetworkManager", "org.freedesktop.NetworkManager", "State", "PrimaryConnection")
    if lines and len(lines) >= 2:
        try:
            nm_state = int(lines[0].split()[-1])
        except ValueError:
            nm_state = 0
        primary_ac = lines[1].split()[-1].strip('"')
        ac_paths = []
        if primary_ac and primary_ac != "/":
            ac_paths.append(primary_ac)
        if len(lines) >= 3:
            for p in re.findall(r'"(/org/freedesktop/NetworkManager/ActiveConnection/[^"]+)"', lines[2]):
                if p not in ac_paths:
                    ac_paths.append(p)
        if nm_state >= 60 and ac_paths:
            all_ids = set()
            all_uuids = set()
            all_gws = set()
            all_ipv4 = []
            for ac_path in ac_paths:
                ac = busctl_get("org.freedesktop.NetworkManager", ac_path, "org.freedesktop.NetworkManager.Connection.Active", "Id", "Uuid", "Ip4Config")
                if not ac or len(ac) < 3:
                    continue
                m_id = re.match(r'^s\s+"(.*)"$', ac[0])
                m_uuid = re.match(r'^s\s+"(.*)"$', ac[1])
                if m_id and m_id.group(1):
                    all_ids.add(m_id.group(1))
                if m_uuid and m_uuid.group(1):
                    all_uuids.add(m_uuid.group(1))
                ip4_path = ac[2].split()[-1].strip('"')
                if not ip4_path or ip4_path == "/":
                    continue
                ip = busctl_get("org.freedesktop.NetworkManager", ip4_path, "org.freedesktop.NetworkManager.IP4Config", "Gateway", "AddressData")
                if not ip:
                    continue
                mgw = re.match(r'^s\s+"(.*)"$', ip[0])
                if mgw and mgw.group(1):
                    all_gws.add(mgw.group(1))
                    if ac_path == primary_ac and gateway is None:
                        gateway = mgw.group(1)
                if len(ip) >= 2:
                    for addr in re.findall(r'"address"\s+s\s+"([0-9.]+)"', ip[1]):
                        if not addr.startswith("127.") and addr not in all_ipv4:
                            all_ipv4.append(addr)
            ipv4 = all_ipv4
            if gateway is None and all_gws:
                gateway = sorted(all_gws)[0]
            ok = True
            if gateways and not any(g in gateways for g in all_gws):
                ok = False
            if conns and not any(c in conns for c in (all_ids | all_uuids)):
                ok = False
            if subnets:
                nets = [ipaddress.ip_network(s, strict=False) for s in subnets]
                if not any(ipaddress.ip_address(a) in n for a in ipv4 for n in nets):
                    ok = False
            net_ok = ok

env = os.environ.copy()
env.setdefault("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")
units = {}
r = subprocess.run(["systemctl", "--user", "list-units", "cells-job-*", "--all", "--output=json"], capture_output=True, text=True, env=env)
if r.returncode == 0 and r.stdout.strip():
    try:
        for u in json.loads(r.stdout):
            name = u.get("unit", "")
            if not name.startswith("cells-job-"):
                continue
            show = subprocess.run(
                ["systemctl", "--user", "show", name, "-p", "ActiveState", "-p", "SubState", "-p", "Result", "-p", "ExecMainStatus", "-p", "MemoryCurrent"],
                capture_output=True, text=True, env=env,
            )
            props = {}
            for ln in show.stdout.splitlines():
                if "=" in ln:
                    k, v = ln.split("=", 1)
                    props[k] = v
            mem_cur_raw = props.get("MemoryCurrent", "0")
            try:
                mem_cur_mb = int(mem_cur_raw) / (1024 * 1024) if mem_cur_raw.isdigit() else 0.0
            except ValueError:
                mem_cur_mb = 0.0
            units[name] = {
                "active_state": props.get("ActiveState", u.get("active")),
                "sub_state": props.get("SubState", u.get("sub")),
                "result": props.get("Result", ""),
                "exec_main_status": int(props["ExecMainStatus"]) if props.get("ExecMainStatus", "").isdigit() else None,
                "memory_current_mb": round(mem_cur_mb, 2),
            }
    except Exception:
        pass

img_dir = spool / "images"
cached_images = sorted(
    (p.name[:-8] if p.name.endswith(".oci.tar") else p.name[:-6])
    for p in (list(img_dir.glob("*.qcow2")) + list(img_dir.glob("*.oci.tar")))
    if p.is_file()
) if img_dir.is_dir() else []

print(json.dumps({
    "host": cfg["name"],
    "reachable": True,
    "spool": str(spool),
    "mem_available_mb": round(mem_mb, 2),
    "load1": round(load1, 2),
    "cpu_pressure_avg60": cpu_psi_avg60,
    "spool_free_gb": round(free_gb, 2),
    "on_battery": on_bat,
    "network_ok": net_ok,
    "gateway": gateway,
    "ipv4": ipv4,
    "units": units,
    "cached_images": cached_images,
}))
'''

REMOTE_STAGE_IMAGE_SCRIPT = r'''
import fcntl, hashlib, os, subprocess, sys
from pathlib import Path

img_dir = Path(os.path.expanduser(sys.argv[1])) / "images"
sha = sys.argv[2]
ext = sys.argv[3] if len(sys.argv) > 3 else ".qcow2"
img_dir.mkdir(parents=True, exist_ok=True)
dest = img_dir / f"{sha}{ext}"
part = img_dir / f"{sha}{ext}.part"
lock = img_dir / f"{sha}.lock"
fd = os.open(lock, os.O_CREAT | os.O_RDWR, 0o640)
try:
    fcntl.flock(fd, fcntl.LOCK_EX)
    if dest.exists():
        print("ALREADY_PRESENT")
        sys.exit(0)
    if not part.exists():
        print("MISSING_PART", file=sys.stderr)
        sys.exit(2)
    h = hashlib.sha256()
    with part.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    actual = h.hexdigest()
    if actual != sha:
        part.unlink(missing_ok=True)
        print(f"SHA_MISMATCH:{actual}", file=sys.stderr)
        sys.exit(3)
    os.replace(part, dest)
    print("COMMITTED")
finally:
    fcntl.flock(fd, fcntl.LOCK_UN)
    os.close(fd)
'''


def expand_spool(host: HostConfig) -> Path:
    spool = host.spool
    if spool.startswith("~/"):
        if host.transport == "local":
            return Path(os.path.expanduser(spool))
        return Path("/var/lib") / host.user / spool[2:]
    return Path(spool)


def _ssh_base(host: HostConfig, ssh_key: Path | None = None) -> list[str]:
    cmd = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "AddressFamily=inet"]
    if ssh_key:
        cmd += ["-i", str(ssh_key), "-o", "IdentitiesOnly=yes"]
    cmd.append(f"{host.user}@{host.ssh_host}")
    return cmd


def _rsync_rsh(ssh_key: Path | None = None) -> str:
    parts = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "AddressFamily=inet"]
    if ssh_key:
        parts += ["-i", str(ssh_key), "-o", "IdentitiesOnly=yes"]
    return " ".join(shlex.quote(p) for p in parts)


def _mem_available_mb() -> float:
    with open("/proc/meminfo", encoding="utf-8") as f:
        for line in f:
            if line.startswith("MemAvailable:"):
                return float(line.split()[1]) / 1024.0
    return 0.0


def _load1() -> float:
    with open("/proc/loadavg", encoding="utf-8") as f:
        return float(f.read().split()[0])


def _cpu_pressure_avg60(path: str = "/proc/pressure/cpu") -> float | None:
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                if line.startswith("some "):
                    for tok in line.split()[1:]:
                        if tok.startswith("avg60="):
                            return round(float(tok.split("=", 1)[1]), 2)
                    break
    except (OSError, ValueError):
        return None
    return None


def _free_gb(path: Path) -> float:
    path.mkdir(parents=True, exist_ok=True)
    st = os.statvfs(path)
    return (st.f_bavail * st.f_frsize) / (1 << 30)


def _list_cells_units_local() -> dict[str, Any]:
    env = os.environ.copy()
    env.setdefault("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")
    r = subprocess.run(
        ["systemctl", "--user", "list-units", "cells-job-*", "--all", "--output=json"],
        capture_output=True,
        text=True,
        env=env,
    )
    if r.returncode != 0 or not r.stdout.strip():
        return {}
    try:
        data = json.loads(r.stdout)
    except json.JSONDecodeError:
        return {}
    out: dict[str, Any] = {}
    for u in data:
        name = u.get("unit", "")
        if not name.startswith("cells-job-"):
            continue
        show = subprocess.run(
            [
                "systemctl",
                "--user",
                "show",
                name,
                "-p",
                "ActiveState",
                "-p",
                "SubState",
                "-p",
                "Result",
                "-p",
                "ExecMainStatus",
                "-p",
                "MemoryCurrent",
            ],
            capture_output=True,
            text=True,
            env=env,
        )
        props: dict[str, str] = {}
        for ln in show.stdout.splitlines():
            if "=" in ln:
                k, v = ln.split("=", 1)
                props[k] = v
        mem_raw = props.get("MemoryCurrent", "0")
        mem_mb = int(mem_raw) / (1024 * 1024) if mem_raw.isdigit() else 0.0
        out[name] = {
            "active_state": props.get("ActiveState", u.get("active")),
            "sub_state": props.get("SubState", u.get("sub")),
            "result": props.get("Result", ""),
            "exec_main_status": int(props["ExecMainStatus"]) if props.get("ExecMainStatus", "").isdigit() else None,
            "memory_current_mb": round(mem_mb, 2),
        }
    return out


def probe_local(host: HostConfig) -> dict[str, Any]:
    spool = expand_spool(host)
    cachedir_tag(spool)
    on_bat = dbus_on_battery() if host.stop_on_battery else False
    net_info = (
        dbus_network_info()
        if (host.allowed_gateways or host.allowed_subnets or host.allowed_connections)
        else {}
    )
    net_ok = dbus_network_ok(
        {
            "allowed_gateways": host.allowed_gateways,
            "allowed_subnets": host.allowed_subnets,
            "allowed_connections": host.allowed_connections,
        },
        net_info if net_info else None,
    )
    img_dir = spool / "images"
    cached = (
        sorted(
            (p.name[:-8] if p.name.endswith(".oci.tar") else p.name[:-6])
            for p in (list(img_dir.glob("*.qcow2")) + list(img_dir.glob("*.oci.tar")))
            if p.is_file()
        )
        if img_dir.is_dir()
        else []
    )
    return {
        "host": host.name,
        "reachable": True,
        "spool": str(spool),
        "mem_available_mb": round(_mem_available_mb(), 2),
        "load1": round(_load1(), 2),
        "cpu_pressure_avg60": _cpu_pressure_avg60(),
        "spool_free_gb": round(_free_gb(spool), 2),
        "on_battery": on_bat,
        "network_ok": net_ok,
        "gateway": net_info.get("gateway"),
        "ipv4": net_info.get("ipv4", []),
        "units": _list_cells_units_local(),
        "cached_images": cached,
    }


def probe_ssh(host: HostConfig, ssh_key: Path | None = None) -> dict[str, Any]:
    cfg_json = json.dumps(
        {
            "name": host.name,
            "spool": host.spool,
            "stop_on_battery": host.stop_on_battery,
            "allowed_gateways": host.allowed_gateways,
            "allowed_subnets": host.allowed_subnets,
            "allowed_connections": host.allowed_connections,
        }
    )
    cmd = _ssh_base(host, ssh_key) + ["python3", "-", shlex.quote(cfg_json)]
    try:
        r = subprocess.run(cmd, input=REMOTE_PROBE_SCRIPT, capture_output=True, text=True, timeout=20)
        if r.returncode != 0:
            return {"host": host.name, "reachable": False, "unreachable": True, "error": r.stderr.strip()}
        return json.loads(r.stdout)
    except (subprocess.TimeoutExpired, json.JSONDecodeError, OSError) as e:
        return {"host": host.name, "reachable": False, "unreachable": True, "error": str(e)}


def probe_host(host: HostConfig, ssh_key: Path | None = None) -> dict[str, Any]:
    if host.transport == "local":
        return probe_local(host)
    return probe_ssh(host, ssh_key=ssh_key)


class WorkerTransport:
    def __init__(self, paths: CellsPaths, *, ssh_key: Path | None = None):
        self.paths = paths
        self.ssh_key = ssh_key

    def probe(self, host: HostConfig) -> dict[str, Any]:
        return probe_host(host, ssh_key=self.ssh_key)

    def _run_remote(self, host: HostConfig, cmd_str: str, *, stdin_text: str | None = None, timeout: int = 60) -> subprocess.CompletedProcess:
        cmd = _ssh_base(host, self.ssh_key) + [cmd_str]
        return subprocess.run(cmd, input=stdin_text, capture_output=True, text=True, timeout=timeout)

    def _rsync_to(self, host: HostConfig, src: Path, remote_dest: str, *, sparse: bool = False) -> None:
        cmd = ["rsync", "-a", "--partial"]
        if sparse:
            cmd.append("--sparse")
        cmd += ["-e", _rsync_rsh(self.ssh_key), str(src), f"{host.user}@{host.ssh_host}:{remote_dest}"]
        subprocess.run(cmd, check=True, capture_output=True, text=True)

    def _rsync_from(self, host: HostConfig, remote_src: str, local_dest: Path, *, sparse: bool = False) -> None:
        local_dest.parent.mkdir(parents=True, exist_ok=True)
        cmd = ["rsync", "-a", "--partial"]
        if sparse:
            cmd.append("--sparse")
        cmd += ["-e", _rsync_rsh(self.ssh_key), f"{host.user}@{host.ssh_host}:{remote_src}", str(local_dest)]
        subprocess.run(cmd, check=True, capture_output=True, text=True)

    def stage_image_chain(self, host: HostConfig, chain_shas: list[str], *, kind: str = "qcow2") -> None:
        """Stage every missing image layer in ancestor-first order with flock + sha256 verification."""
        if not chain_shas:
            return
        ext = image_ext(kind)
        if host.transport == "local":
            img_dir = expand_spool(host) / "images"
            img_dir.mkdir(parents=True, exist_ok=True)
            for sha in chain_shas:
                src = image_path(self.paths.cache_images, sha, kind)
                dest = img_dir / f"{sha}{ext}"
                with image_lock(img_dir, sha):
                    if dest.exists():
                        continue
                    part = img_dir / f"{sha}{ext}.part"
                    try:
                        os.link(src, part)
                    except OSError:
                        shutil.copy2(src, part)
                    if sha256_qcow2(part) != sha:
                        part.unlink(missing_ok=True)
                        raise RuntimeError(f"local image checksum mismatch for {sha}")
                    os.replace(part, dest)
            return

        # SSH worker
        spool_expr = host.spool
        self._run_remote(host, f"mkdir -p {spool_expr}/images")
        for sha in chain_shas:
            chk = self._run_remote(host, f"test -f {spool_expr}/images/{sha}{ext}")
            if chk.returncode == 0:
                continue
            src = image_path(self.paths.cache_images, sha, kind)
            self._rsync_to(host, src, f"{spool_expr}/images/{sha}{ext}.part", sparse=True)
            r = self._run_remote(
                host,
                f"python3 - {shlex.quote(spool_expr)} {shlex.quote(sha)} {shlex.quote(ext)}",
                stdin_text=REMOTE_STAGE_IMAGE_SCRIPT,
                timeout=300,
            )
            if r.returncode != 0:
                raise RuntimeError(f"failed to commit image {sha} on {host.name}: {r.stderr}")

    def stage_and_launch(
        self,
        host: HostConfig,
        job_id: str,
        manifest: JobManifest,
        *,
        image_sha: str | None,
        chain_shas: list[str],
        bundle_base_qcow2: Path | None,
        seed_iso_path: Path | None,
        inputs_iso_path: Path | None,
        image_kind: str = "qcow2",
        inputs_tar_path: Path | None = None,
        vcpus_override: int | None = None,
    ) -> str:
        """Stage files into worker run dir and start detached transient systemd user service."""
        unit = f"cells-job-{job_id}"
        self.stage_image_chain(host, chain_shas, kind=image_kind)
        eff_vcpus = vcpus_override if vcpus_override is not None else manifest.vcpus

        if manifest.runtime == "container":
            image_oci = manifest.image_from[4:] if manifest.image_from.startswith("oci:") else None
            image_tar_rel: str | None = None
            if bundle_base_qcow2 is not None:
                image_tar_rel = "image.tar"
            elif image_sha is not None:
                image_tar_rel = f"../../images/{image_sha}.oci.tar"
            elif image_oci is None:
                raise ValueError("container job requires oci:, cache:, or bundle-local image tar")
            runner_cfg: dict[str, Any] = {
                "job_id": job_id,
                "runtime": "container",
                "vcpus": eff_vcpus,
                "memory_mb": manifest.memory_mb,
                "disk_gb": manifest.disk_gb,
                "image_oci": image_oci,
                "image_tar_relpath": image_tar_rel,
                "container_command": manifest.container_command,
                "container_workdir": manifest.container_workdir,
                "container_env": manifest.container_env,
                "inputs_tar": "inputs.tar" if inputs_tar_path else None,
                "network": manifest.network,
                "outputs_enabled": manifest.outputs_enabled,
                "cache_publish": manifest.cache_publish,
                "timeout_sec": manifest.timeout_sec,
                "boot_timeout_sec": manifest.boot_timeout_sec,
                "stop_on_battery": host.stop_on_battery,
                "allowed_gateways": host.allowed_gateways,
                "allowed_subnets": host.allowed_subnets,
                "allowed_connections": host.allowed_connections,
                "preempt_below_mem_mb": host.preempt_below_mem_mb,
            }
            cpu_quota_pct: int | None = eff_vcpus * 100
        else:
            if bundle_base_qcow2 is not None:
                backing_rel = "base.qcow2"
            elif image_sha is not None:
                backing_rel = f"../../images/{image_sha}.qcow2"
            else:
                raise ValueError("job requires either cached image_sha or bundle_base_qcow2")
            runner_cfg = {
                "job_id": job_id,
                "runtime": "vm",
                "vcpus": eff_vcpus,
                "memory_mb": manifest.memory_mb,
                "disk_gb": manifest.disk_gb,
                "backing_relpath": backing_rel,
                "seed_iso": "seed.iso" if seed_iso_path else None,
                "inputs_iso": "inputs.iso" if inputs_iso_path else None,
                "network": manifest.network,
                "firmware": manifest.firmware,
                "outputs_enabled": manifest.outputs_enabled,
                "timeout_sec": manifest.timeout_sec,
                "boot_timeout_sec": manifest.boot_timeout_sec,
                "stop_on_battery": host.stop_on_battery,
                "allowed_gateways": host.allowed_gateways,
                "allowed_subnets": host.allowed_subnets,
                "allowed_connections": host.allowed_connections,
                "preempt_below_mem_mb": host.preempt_below_mem_mb,
            }
            cpu_quota_pct = None

        bundle_base_name = "image.tar" if manifest.runtime == "container" else "base.qcow2"

        if host.transport == "local":
            spool = expand_spool(host)
            cachedir_tag(spool)
            run_dir = spool / "runs" / job_id
            if run_dir.exists():
                shutil.rmtree(run_dir)
            runner_py, cfg_json = write_runner_tree(run_dir, runner_cfg)
            if bundle_base_qcow2:
                shutil.copy2(bundle_base_qcow2, run_dir / bundle_base_name)
            if seed_iso_path:
                shutil.copy2(seed_iso_path, run_dir / "seed.iso")
            if inputs_iso_path:
                shutil.copy2(inputs_iso_path, run_dir / "inputs.iso")
            if inputs_tar_path:
                shutil.copy2(inputs_tar_path, run_dir / "inputs.tar")
            uid_runtime = os.environ.get("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")
            argv = systemd_run_argv(
                unit=unit,
                memory_mb=manifest.memory_mb,
                swap_max_mb=host.cgroup_swap_max_mb,
                cpu_weight=host.cgroup_cpu_weight,
                oom_score_adj=host.oom_score_adj,
                runner_py=str(runner_py),
                config_json=str(cfg_json),
                uid_runtime=uid_runtime,
                cpu_quota_pct=cpu_quota_pct,
            )
            env = os.environ.copy()
            env["XDG_RUNTIME_DIR"] = uid_runtime
            subprocess.run(argv, check=True, capture_output=True, text=True, env=env)
            return unit

        # SSH worker
        spool_expr = host.spool
        remote_run = f"{spool_expr}/runs/{job_id}"
        stage_local = self.paths.staging / f"stage-{job_id}"
        if stage_local.exists():
            shutil.rmtree(stage_local)
        try:
            write_runner_tree(stage_local, runner_cfg)
            self._run_remote(host, f"rm -rf {remote_run} && mkdir -p {remote_run}")
            self._rsync_to(host, stage_local / "runner.py", f"{remote_run}/runner.py")
            self._rsync_to(host, stage_local / "runner-config.json", f"{remote_run}/runner-config.json")
            if bundle_base_qcow2:
                self._rsync_to(host, bundle_base_qcow2, f"{remote_run}/{bundle_base_name}", sparse=True)
            if seed_iso_path:
                self._rsync_to(host, seed_iso_path, f"{remote_run}/seed.iso")
            if inputs_iso_path:
                self._rsync_to(host, inputs_iso_path, f"{remote_run}/inputs.iso")
            if inputs_tar_path:
                self._rsync_to(host, inputs_tar_path, f"{remote_run}/inputs.tar")
            argv = systemd_run_argv(
                unit=unit,
                memory_mb=manifest.memory_mb,
                swap_max_mb=host.cgroup_swap_max_mb,
                cpu_weight=host.cgroup_cpu_weight,
                oom_score_adj=host.oom_score_adj,
                runner_py=f"$RUN_DIR/runner.py",
                config_json=f"$RUN_DIR/runner-config.json",
                cpu_quota_pct=cpu_quota_pct,
            )
            launch_sh = (
                f"export XDG_RUNTIME_DIR=/run/user/$(id -u); "
                f"RUN_DIR={remote_run}; "
                + " ".join(
                    a if "$RUN_DIR" in a else shlex.quote(a)
                    for a in argv
                )
            )
            r = self._run_remote(host, launch_sh, timeout=30)
            if r.returncode != 0:
                raise RuntimeError(f"systemd-run failed on {host.name}: {r.stderr}")
            return unit
        finally:
            shutil.rmtree(stage_local, ignore_errors=True)

    def sync_logs(self, host: HostConfig, job_id: str) -> None:
        store = self.paths.job_store(job_id)
        store.mkdir(parents=True, exist_ok=True)
        if host.transport == "local":
            run_dir = expand_spool(host) / "runs" / job_id
            for fname in ("job.log", "console.log", "qemu.stderr"):
                src = run_dir / fname
                if src.is_file():
                    shutil.copy2(src, store / fname)
            return
        remote_run = f"{host.spool}/runs/{job_id}"
        for fname in ("job.log", "console.log", "qemu.stderr"):
            try:
                self._rsync_from(host, f"{remote_run}/{fname}", store / fname)
            except subprocess.CalledProcessError:
                pass

    def read_runner_state(self, host: HostConfig, job_id: str) -> str | None:
        if host.transport == "local":
            p = expand_spool(host) / "runs" / job_id / "runner.state"
            return p.read_text(encoding="utf-8").strip() if p.is_file() else None
        r = self._run_remote(host, f"cat {host.spool}/runs/{job_id}/runner.state 2>/dev/null || true", timeout=15)
        txt = r.stdout.strip()
        return txt or None

    def collect_outputs(self, host: HostConfig, job_id: str) -> list[str]:
        dest = self.paths.job_outputs(job_id)
        if host.transport == "local":
            tar_p = expand_spool(host) / "runs" / job_id / "outputs.tar"
            if not tar_p.is_file():
                return []
            return safe_extract_tar(tar_p, dest)
        tmp_tar = self.paths.staging / f"outputs-{job_id}.tar"
        try:
            self._rsync_from(host, f"{host.spool}/runs/{job_id}/outputs.tar", tmp_tar)
            return safe_extract_tar(tmp_tar, dest)
        except subprocess.CalledProcessError:
            return []
        finally:
            tmp_tar.unlink(missing_ok=True)

    def pull_overlay(self, host: HostConfig, job_id: str, dest: Path, *, filename: str = "disk.qcow2") -> Path:
        if host.transport == "local":
            src = expand_spool(host) / "runs" / job_id / filename
            shutil.copy2(src, dest)
            return dest
        self._rsync_from(host, f"{host.spool}/runs/{job_id}/{filename}", dest, sparse=True)
        return dest

    def cancel_unit(self, host: HostConfig, job_id: str) -> None:
        unit = f"cells-job-{job_id}.service"
        if host.transport == "local":
            env = os.environ.copy()
            env.setdefault("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")
            subprocess.run(["systemctl", "--user", "stop", unit], capture_output=True, env=env)
            return
        self._run_remote(host, f"XDG_RUNTIME_DIR=/run/user/$(id -u) systemctl --user stop {shlex.quote(unit)} || true", timeout=20)

    def cleanup_run(self, host: HostConfig, job_id: str) -> None:
        if host.transport == "local":
            shutil.rmtree(expand_spool(host) / "runs" / job_id, ignore_errors=True)
            return
        self._run_remote(host, f"rm -rf {host.spool}/runs/{job_id}", timeout=30)
