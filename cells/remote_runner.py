from __future__ import annotations

import ipaddress
import json
import os
import re
import shutil
import stat
import subprocess
import tarfile
from pathlib import Path
from typing import Any

PREEMPT_EXIT = 75
TIMEOUT_EXIT = 124
EXIT_SENTINEL = re.compile(rb"^(?:CELLS_JOB_EXIT|HASKOIN_JOB_EXIT)=(\d+)\s*$", re.M)

OVMF_PAIRS = (
    ("/usr/share/OVMF/OVMF_CODE_4M.fd", "/usr/share/OVMF/OVMF_VARS_4M.fd"),
    ("/usr/share/OVMF/OVMF_CODE.fd", "/usr/share/OVMF/OVMF_VARS.fd"),
    ("/usr/share/edk2/ovmf/OVMF_CODE.fd", "/usr/share/edk2/ovmf/OVMF_VARS.fd"),
    ("/usr/share/edk2/ovmf/OVMF_CODE_4M.fd", "/usr/share/edk2/ovmf/OVMF_VARS_4M.fd"),
)


def parse_exit_sentinel(job_log: bytes, console_log: bytes = b"") -> int | None:
    for blob in (job_log, console_log):
        m = list(EXIT_SENTINEL.finditer(blob))
        if m:
            return int(m[-1].group(1))
    return None


def safe_extract_tar(tar_path: Path, dest: Path) -> list[str]:
    """Safely extract a tar archive into dest, rejecting traversal, links, and special files."""
    dest = dest.resolve()
    dest.mkdir(parents=True, exist_ok=True)
    if not tar_path.exists() or tar_path.stat().st_size == 0:
        return []
    extracted: list[str] = []
    with tarfile.open(tar_path, "r:*") as tf:
        members = tf.getmembers()
        for m in members:
            name = m.name
            if not name or name in (".", "./"):
                continue
            if name.startswith("/") or name.startswith("\\") or "\\" in name:
                raise ValueError(f"unsafe tar path: {name!r}")
            parts = Path(name).parts
            if any(part == ".." for part in parts):
                raise ValueError(f"unsafe tar traversal: {name!r}")
            if m.issym() or m.islnk():
                raise ValueError(f"tar link not allowed: {name!r}")
            if m.isdev() or m.isfifo():
                raise ValueError(f"tar special file not allowed: {name!r}")
            if not (m.isfile() or m.isdir()):
                raise ValueError(f"tar unsupported entry type: {name!r}")
            target = (dest / name).resolve()
            if target != dest and not str(target).startswith(str(dest) + os.sep):
                raise ValueError(f"tar escapes dest: {name!r}")
        for m in members:
            if not m.name or m.name in (".", "./"):
                continue
            target = dest / m.name
            if m.isdir():
                target.mkdir(parents=True, exist_ok=True)
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                src = tf.extractfile(m)
                if src is not None:
                    with src, target.open("wb") as out:
                        shutil.copyfileobj(src, out)
                    os.chmod(target, m.mode & 0o755)
                    extracted.append(str(Path(m.name)))
    return extracted


def cachedir_tag(spool: Path) -> None:
    spool.mkdir(parents=True, exist_ok=True)
    tag = spool / "CACHEDIR.TAG"
    if not tag.exists():
        tag.write_text(
            "Signature: 8a477f597d28d172789f06886806bc55\n"
            "# Created by cells — ephemeral VM overlays, container storage, and cached images.\n",
            encoding="utf-8",
        )
    try:
        subprocess.run(["chattr", "+C", str(spool)], check=False, capture_output=True)
    except FileNotFoundError:
        pass


def find_ovmf_pair() -> tuple[str, str]:
    for code, vars_f in OVMF_PAIRS:
        if os.path.isfile(code) and os.path.isfile(vars_f):
            return code, vars_f
    raise FileNotFoundError("UEFI firmware requested but no OVMF_CODE/OVMF_VARS pair found")


def build_qemu_cmd(
    *,
    vcpus: int,
    memory_mb: int,
    disk_path: str = "disk.qcow2",
    seed_iso: str | None = None,
    inputs_iso: str | None = None,
    network: str = "none",
    firmware: str = "bios",
    outputs_enabled: bool = False,
    ovmf_code: str | None = None,
    ovmf_vars: str | None = None,
) -> list[str]:
    cmd = [
        "qemu-system-x86_64",
        "-enable-kvm",
        "-cpu",
        "host",
        "-smp",
        str(vcpus),
        "-m",
        f"{memory_mb}M",
        "-drive",
        f"file={disk_path},if=virtio",
    ]
    if firmware == "uefi":
        if not ovmf_code or not ovmf_vars:
            ovmf_code, ovmf_vars = find_ovmf_pair()
        cmd += [
            "-drive",
            f"if=pflash,format=raw,readonly=on,file={ovmf_code}",
            "-drive",
            f"if=pflash,format=raw,file={ovmf_vars}",
        ]
    if seed_iso:
        cmd += ["-drive", f"file={seed_iso},if=virtio,media=cdrom,readonly=on"]
    if inputs_iso:
        cmd += ["-drive", f"file={inputs_iso},if=virtio,media=cdrom,readonly=on"]
    cmd += [
        "-device",
        "virtio-serial-pci",
        "-chardev",
        "file,id=joblog,path=job.log",
        "-device",
        "virtserialport,chardev=joblog,name=job.log",
    ]
    if outputs_enabled:
        cmd += [
            "-chardev",
            "file,id=jobout,path=outputs.tar",
            "-device",
            "virtserialport,chardev=jobout,name=job.outputs",
        ]
    if network == "internet":
        cmd += ["-nic", "user,model=virtio-net-pci"]
    else:
        cmd += ["-nic", "none"]
    cmd += [
        "-display",
        "none",
        "-serial",
        "file:console.log",
    ]
    return cmd


def build_podman_cmd(
    *,
    name: str,
    storage_root: str,
    runroot: str,
    image_ref: str,
    command: list[str],
    workdir: str = "/work",
    work_host_dir: str,
    inputs_host_dir: str | None = None,
    artifacts_host_dir: str | None = None,
    env: dict[str, str] | None = None,
    network: str = "none",
    keep_container: bool = False,
) -> list[str]:
    cmd = [
        "podman",
        "--root",
        storage_root,
        "--runroot",
        runroot,
        "run",
        "--name",
        name,
        "--init",
        "--cgroups=disabled",
        "--security-opt",
        "label=disable",
        "--workdir",
        workdir,
    ]
    if not keep_container:
        cmd.append("--rm")
    if network != "internet":
        cmd.append("--network=none")
    cmd += ["-v", f"{work_host_dir}:/work"]
    if inputs_host_dir:
        cmd += ["-v", f"{inputs_host_dir}:/run/job/inputs:ro"]
    if artifacts_host_dir:
        cmd += ["-v", f"{artifacts_host_dir}:/job/artifacts"]
    for k, v in sorted((env or {}).items()):
        cmd += ["-e", f"{k}={v}"]
    cmd.append(image_ref)
    cmd.extend(command)
    return cmd


def systemd_run_argv(
    *,
    unit: str,
    memory_mb: int,
    swap_max_mb: int,
    cpu_weight: int,
    oom_score_adj: int,
    runner_py: str,
    config_json: str,
    uid_runtime: str | None = None,
    cpu_quota_pct: int | None = None,
) -> list[str]:
    props = [
        f"MemoryHigh={memory_mb + 512}M",
        f"MemoryMax={memory_mb + 1024}M",
        f"MemorySwapMax={swap_max_mb}M",
        f"CPUWeight={cpu_weight}",
        f"OOMScoreAdjust={oom_score_adj}",
        "OOMPolicy=kill",
        "ManagedOOMMemoryPressure=kill",
        "KillMode=control-group",
        "CollectMode=inactive-or-failed",
    ]
    if cpu_quota_pct is not None and cpu_quota_pct > 0:
        props.append(f"CPUQuota={cpu_quota_pct}%")
    cmd = ["systemd-run", "--user", f"--unit={unit}"]
    for p in props:
        cmd.append(f"--property={p}")
    # ConditionACPower is intentionally omitted: it does not stop running units.
    if uid_runtime:
        cmd.append(f"--setenv=XDG_RUNTIME_DIR={uid_runtime}")
    cmd.extend(["--", "python3", "-u", runner_py, config_json])
    return cmd


# --- Unprivileged system D-Bus queries (verified on Ubuntu 26.04 and Fedora 45) ---


def _busctl_get(dest: str, obj: str, iface: str, *props: str) -> list[str] | None:
    r = subprocess.run(
        ["busctl", "--system", "get-property", dest, obj, iface, *props],
        capture_output=True,
        text=True,
        timeout=5,
    )
    if r.returncode != 0:
        return None
    return [line.strip() for line in r.stdout.splitlines() if line.strip()]


def dbus_on_battery() -> bool:
    lines = _busctl_get(
        "org.freedesktop.UPower",
        "/org/freedesktop/UPower",
        "org.freedesktop.UPower",
        "OnBattery",
    )
    if not lines:
        return False
    tokens = lines[0].split()
    return bool(tokens) and tokens[-1].lower() == "true"


def dbus_network_info() -> dict[str, Any]:
    info: dict[str, Any] = {
        "nm_state": None,
        "connection_id": None,
        "connection_uuid": None,
        "connection_ids": [],
        "connection_uuids": [],
        "gateway": None,
        "gateways": [],
        "ipv4": [],
    }
    lines = _busctl_get(
        "org.freedesktop.NetworkManager",
        "/org/freedesktop/NetworkManager",
        "org.freedesktop.NetworkManager",
        "State",
        "PrimaryConnection",
        "ActiveConnections",
    )
    if not lines or len(lines) < 2:
        lines = _busctl_get(
            "org.freedesktop.NetworkManager",
            "/org/freedesktop/NetworkManager",
            "org.freedesktop.NetworkManager",
            "State",
            "PrimaryConnection",
        )
    if not lines or len(lines) < 2:
        return info
    try:
        info["nm_state"] = int(lines[0].split()[-1])
    except ValueError:
        return info
    primary_ac = lines[1].split()[-1].strip('"')
    ac_paths: list[str] = []
    if primary_ac and primary_ac != "/":
        ac_paths.append(primary_ac)
    if len(lines) >= 3:
        for p in re.findall(r'"(/org/freedesktop/NetworkManager/ActiveConnection/[^"]+)"', lines[2]):
            if p not in ac_paths:
                ac_paths.append(p)
    if not ac_paths:
        return info
    for ac_path in ac_paths:
        ac_lines = _busctl_get(
            "org.freedesktop.NetworkManager",
            ac_path,
            "org.freedesktop.NetworkManager.Connection.Active",
            "Id",
            "Uuid",
            "Ip4Config",
        )
        if not ac_lines or len(ac_lines) < 3:
            continue
        m_id = re.match(r'^s\s+"(.*)"$', ac_lines[0])
        m_uuid = re.match(r'^s\s+"(.*)"$', ac_lines[1])
        cid = m_id.group(1) if m_id else None
        cuuid = m_uuid.group(1) if m_uuid else None
        if cid and cid not in info["connection_ids"]:
            info["connection_ids"].append(cid)
        if cuuid and cuuid not in info["connection_uuids"]:
            info["connection_uuids"].append(cuuid)
        if ac_path == primary_ac:
            info["connection_id"] = cid
            info["connection_uuid"] = cuuid
        ip4_path = ac_lines[2].split()[-1].strip('"')
        if not ip4_path or ip4_path == "/":
            continue
        ip_lines = _busctl_get(
            "org.freedesktop.NetworkManager",
            ip4_path,
            "org.freedesktop.NetworkManager.IP4Config",
            "Gateway",
            "AddressData",
        )
        if not ip_lines:
            continue
        m_gw = re.match(r'^s\s+"(.*)"$', ip_lines[0])
        if m_gw and m_gw.group(1):
            gw = m_gw.group(1)
            if gw not in info["gateways"]:
                info["gateways"].append(gw)
            if ac_path == primary_ac and info["gateway"] is None:
                info["gateway"] = gw
        if len(ip_lines) >= 2:
            for addr in re.findall(r'"address"\s+s\s+"([0-9.]+)"', ip_lines[1]):
                if not addr.startswith("127.") and addr not in info["ipv4"]:
                    info["ipv4"].append(addr)
    if info["gateway"] is None and info["gateways"]:
        info["gateway"] = info["gateways"][0]
    return info


def dbus_network_ok(cfg: dict[str, Any], info: dict[str, Any] | None = None) -> bool:
    gateways = cfg.get("allowed_gateways") or []
    subnets = cfg.get("allowed_subnets") or []
    conns = cfg.get("allowed_connections") or []
    if not gateways and not subnets and not conns:
        return True
    info = info if info is not None else dbus_network_info()
    state = info.get("nm_state")
    if state is None or state < 60:
        return False
    all_gws = list(info.get("gateways") or [])
    if info.get("gateway") and info["gateway"] not in all_gws:
        all_gws.append(info["gateway"])
    if gateways and not any(g in gateways for g in all_gws):
        return False
    all_conns = set(info.get("connection_ids") or []) | set(info.get("connection_uuids") or [])
    if info.get("connection_id"):
        all_conns.add(info["connection_id"])
    if info.get("connection_uuid"):
        all_conns.add(info["connection_uuid"])
    if conns and not any(c in conns for c in all_conns):
        return False
    if subnets:
        nets = [ipaddress.ip_network(s, strict=False) for s in subnets]
        addrs = info.get("ipv4") or []
        if not any(ipaddress.ip_address(a) in n for a in addrs for n in nets):
            return False
    return True


# Self-contained single-file script shipped into each worker run directory.
# Supports both `vm` (QEMU/KVM) and `container` (rootless Podman) runtimes with zero worker install.
RUNNER_SOURCE = r'''#!/usr/bin/env python3
"""Self-contained ephemeral cells job runner (zero worker installation)."""
from __future__ import annotations

import ipaddress
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tarfile
import threading
import time
from pathlib import Path

PREEMPT_EXIT = 75
TIMEOUT_EXIT = 124
OVMF_PAIRS = (
    ("/usr/share/OVMF/OVMF_CODE_4M.fd", "/usr/share/OVMF/OVMF_VARS_4M.fd"),
    ("/usr/share/OVMF/OVMF_CODE.fd", "/usr/share/OVMF/OVMF_VARS.fd"),
    ("/usr/share/edk2/ovmf/OVMF_CODE.fd", "/usr/share/edk2/ovmf/OVMF_VARS.fd"),
    ("/usr/share/edk2/ovmf/OVMF_CODE_4M.fd", "/usr/share/edk2/ovmf/OVMF_VARS_4M.fd"),
)


def write_state(run_dir: Path, msg: str) -> None:
    tmp = run_dir / ".runner.state.tmp"
    tmp.write_text(msg + "\n", encoding="utf-8")
    tmp.replace(run_dir / "runner.state")


def _busctl_get(dest: str, obj: str, iface: str, *props: str) -> list[str] | None:
    try:
        r = subprocess.run(
            ["busctl", "--system", "get-property", dest, obj, iface, *props],
            capture_output=True,
            text=True,
            timeout=5,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if r.returncode != 0:
        return None
    return [line.strip() for line in r.stdout.splitlines() if line.strip()]


def on_battery() -> bool:
    lines = _busctl_get(
        "org.freedesktop.UPower",
        "/org/freedesktop/UPower",
        "org.freedesktop.UPower",
        "OnBattery",
    )
    if not lines:
        return False
    tokens = lines[0].split()
    return bool(tokens) and tokens[-1].lower() == "true"


def mem_available_mb(meminfo_path: str = "/proc/meminfo") -> float | None:
    try:
        with open(meminfo_path, "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    parts = line.split()
                    if len(parts) >= 2:
                        return int(parts[1]) / 1024.0
    except OSError:
        return None
    return None


def network_ok(cfg: dict) -> bool:
    gateways = cfg.get("allowed_gateways") or []
    subnets = cfg.get("allowed_subnets") or []
    conns = cfg.get("allowed_connections") or []
    if not gateways and not subnets and not conns:
        return True
    lines = _busctl_get(
        "org.freedesktop.NetworkManager",
        "/org/freedesktop/NetworkManager",
        "org.freedesktop.NetworkManager",
        "State",
        "PrimaryConnection",
        "ActiveConnections",
    )
    if not lines or len(lines) < 2:
        lines = _busctl_get(
            "org.freedesktop.NetworkManager",
            "/org/freedesktop/NetworkManager",
            "org.freedesktop.NetworkManager",
            "State",
            "PrimaryConnection",
        )
    if not lines or len(lines) < 2:
        return False
    try:
        state = int(lines[0].split()[-1])
    except ValueError:
        return False
    if state < 60:
        return False
    primary_ac = lines[1].split()[-1].strip('"')
    ac_paths: list[str] = []
    if primary_ac and primary_ac != "/":
        ac_paths.append(primary_ac)
    if len(lines) >= 3:
        for p in re.findall(r'"(/org/freedesktop/NetworkManager/ActiveConnection/[^"]+)"', lines[2]):
            if p not in ac_paths:
                ac_paths.append(p)
    if not ac_paths:
        return False
    all_conns: set[str] = set()
    all_gws: set[str] = set()
    all_addrs: list[str] = []
    for ac_path in ac_paths:
        ac_lines = _busctl_get(
            "org.freedesktop.NetworkManager",
            ac_path,
            "org.freedesktop.NetworkManager.Connection.Active",
            "Id",
            "Uuid",
            "Ip4Config",
        )
        if not ac_lines or len(ac_lines) < 3:
            continue
        m_id = re.match(r'^s\s+"(.*)"$', ac_lines[0])
        m_uuid = re.match(r'^s\s+"(.*)"$', ac_lines[1])
        if m_id and m_id.group(1):
            all_conns.add(m_id.group(1))
        if m_uuid and m_uuid.group(1):
            all_conns.add(m_uuid.group(1))
        ip4_path = ac_lines[2].split()[-1].strip('"')
        if not ip4_path or ip4_path == "/":
            continue
        ip_lines = _busctl_get(
            "org.freedesktop.NetworkManager",
            ip4_path,
            "org.freedesktop.NetworkManager.IP4Config",
            "Gateway",
            "AddressData",
        )
        if not ip_lines:
            continue
        m_gw = re.match(r'^s\s+"(.*)"$', ip_lines[0])
        if m_gw and m_gw.group(1):
            all_gws.add(m_gw.group(1))
        if len(ip_lines) >= 2:
            for a in re.findall(r'"address"\s+s\s+"([0-9.]+)"', ip_lines[1]):
                if not a.startswith("127.") and a not in all_addrs:
                    all_addrs.append(a)
    if gateways and not any(g in gateways for g in all_gws):
        return False
    if conns and not any(c in conns for c in all_conns):
        return False
    if subnets:
        nets = [ipaddress.ip_network(s, strict=False) for s in subnets]
        if not any(ipaddress.ip_address(a) in n for a in all_addrs for n in nets):
            return False
    return True


def safe_extract_tar(tar_path: Path, dest: Path) -> None:
    dest = dest.resolve()
    dest.mkdir(parents=True, exist_ok=True)
    if not tar_path.exists() or tar_path.stat().st_size == 0:
        return
    with tarfile.open(tar_path, "r:*") as tf:
        members = tf.getmembers()
        for m in members:
            name = m.name
            if not name or name in (".", "./"):
                continue
            if name.startswith("/") or name.startswith("\\") or "\\" in name:
                raise ValueError(f"unsafe tar path: {name!r}")
            if any(part == ".." for part in Path(name).parts):
                raise ValueError(f"unsafe tar traversal: {name!r}")
            if m.issym() or m.islnk() or m.isdev() or m.isfifo():
                raise ValueError(f"disallowed tar entry: {name!r}")
            target = (dest / name).resolve()
            if target != dest and not str(target).startswith(str(dest) + os.sep):
                raise ValueError(f"tar escapes dest: {name!r}")
        for m in members:
            if not m.name or m.name in (".", "./"):
                continue
            target = dest / m.name
            if m.isdir():
                target.mkdir(parents=True, exist_ok=True)
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                src = tf.extractfile(m)
                if src is not None:
                    with src, target.open("wb") as out:
                        shutil.copyfileobj(src, out)
                    os.chmod(target, m.mode & 0o755)


def pack_dir_to_tar(src_dir: Path, out_tar: Path) -> None:
    with tarfile.open(out_tar, "w") as tf:
        if src_dir.is_dir():
            for p in sorted(src_dir.rglob("*")):
                if p.is_symlink():
                    continue
                rel = str(p.relative_to(src_dir)).replace("\\", "/")
                tf.add(p, arcname=rel, recursive=False)


def build_qemu_cmd(cfg: dict, run_dir: Path) -> list[str]:
    if cfg.get("qemu_cmd"):
        return list(cfg["qemu_cmd"])
    cmd = [
        "qemu-system-x86_64",
        "-enable-kvm",
        "-cpu",
        "host",
        "-smp",
        str(cfg["vcpus"]),
        "-m",
        f"{cfg['memory_mb']}M",
        "-drive",
        "file=disk.qcow2,if=virtio",
    ]
    if cfg.get("firmware") == "uefi":
        pair = None
        for code, vars_f in OVMF_PAIRS:
            if os.path.isfile(code) and os.path.isfile(vars_f):
                pair = (code, vars_f)
                break
        if not pair:
            raise RuntimeError("UEFI requested but no OVMF firmware found on worker")
        local_vars = run_dir / "OVMF_VARS.fd"
        if not local_vars.exists():
            shutil.copy2(pair[1], local_vars)
        cmd += [
            "-drive",
            f"if=pflash,format=raw,readonly=on,file={pair[0]}",
            "-drive",
            f"if=pflash,format=raw,file={local_vars}",
        ]
    if cfg.get("seed_iso"):
        cmd += ["-drive", f"file={cfg['seed_iso']},if=virtio,media=cdrom,readonly=on"]
    if cfg.get("inputs_iso"):
        cmd += ["-drive", f"file={cfg['inputs_iso']},if=virtio,media=cdrom,readonly=on"]
    cmd += [
        "-device",
        "virtio-serial-pci",
        "-chardev",
        "file,id=joblog,path=job.log",
        "-device",
        "virtserialport,chardev=joblog,name=job.log",
    ]
    if cfg.get("outputs_enabled"):
        cmd += [
            "-chardev",
            "file,id=jobout,path=outputs.tar",
            "-device",
            "virtserialport,chardev=jobout,name=job.outputs",
        ]
    if cfg.get("network") == "internet":
        cmd += ["-nic", "user,model=virtio-net-pci"]
    else:
        cmd += ["-nic", "none"]
    cmd += ["-display", "none", "-serial", "file:console.log"]
    return cmd


def _terminate_proc(proc: subprocess.Popen, grace: float = 5.0) -> None:
    if proc.poll() is not None:
        return
    try:
        proc.terminate()
    except OSError:
        return
    deadline = time.monotonic() + grace
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return
        time.sleep(0.1)
    try:
        proc.kill()
    except OSError:
        pass


def _podman_base(run_dir: Path) -> list[str]:
    spool = run_dir.parent.parent
    storage = spool / "containers" / "storage"
    storage.mkdir(parents=True, exist_ok=True)
    runroot = f"/run/user/{os.getuid()}/cells-containers"
    return ["podman", "--root", str(storage), "--runroot", runroot]


def _prepare_container_image(cfg: dict, run_dir: Path, pbase: list[str], err_file) -> str:
    if cfg.get("image_oci"):
        ref = cfg["image_oci"]
        chk = subprocess.run(pbase + ["image", "exists", ref], stderr=err_file)
        if chk.returncode != 0:
            subprocess.run(pbase + ["pull", "-q", ref], check=True, stdout=err_file, stderr=err_file)
        return ref
    tar_rel = cfg.get("image_tar_relpath")
    if not tar_rel:
        raise RuntimeError("container job missing image_oci or image_tar_relpath")
    tar_path = (run_dir / tar_rel).resolve()
    r = subprocess.run(pbase + ["load", "-q", "-i", str(tar_path)], check=True, capture_output=True, text=True)
    for line in r.stdout.splitlines():
        if "Loaded image" in line and ":" in line:
            return line.split(":", 1)[1].strip()
    raise RuntimeError(f"could not parse loaded image from podman load: {r.stdout!r}")


def _run_with_watchers(
    cfg: dict,
    run_dir: Path,
    proc: subprocess.Popen,
    *,
    enforce_boot_timeout: bool,
    on_stop_cb=None,
) -> tuple[int, str | None]:
    stop_event = threading.Event()
    reason_lock = threading.Lock()
    stop_reason: list[str] = []
    watchers: list[subprocess.Popen] = []

    def trigger_stop(reason: str) -> None:
        with reason_lock:
            if not stop_reason:
                stop_reason.append(reason)
                write_state(run_dir, reason)
        stop_event.set()
        if on_stop_cb:
            try:
                on_stop_cb()
            except Exception:
                pass
        _terminate_proc(proc)

    def handle_sig(_signum, _frame) -> None:
        trigger_stop("canceled")

    signal.signal(signal.SIGTERM, handle_sig)
    signal.signal(signal.SIGINT, handle_sig)

    def watch_upower() -> None:
        try:
            mon = subprocess.Popen(
                [
                    "gdbus",
                    "monitor",
                    "--system",
                    "--dest",
                    "org.freedesktop.UPower",
                    "--object-path",
                    "/org/freedesktop/UPower",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
            )
            watchers.append(mon)
            assert mon.stdout is not None
            for line in mon.stdout:
                if stop_event.is_set():
                    break
                if "OnBattery" in line or "PropertiesChanged" in line:
                    if "'OnBattery': <true>" in line or on_battery():
                        trigger_stop("preempted:battery")
                        break
        except OSError:
            pass

    def watch_nm() -> None:
        try:
            mon = subprocess.Popen(
                [
                    "gdbus",
                    "monitor",
                    "--system",
                    "--dest",
                    "org.freedesktop.NetworkManager",
                    "--object-path",
                    "/org/freedesktop/NetworkManager",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
            )
            watchers.append(mon)
            assert mon.stdout is not None
            for line in mon.stdout:
                if stop_event.is_set():
                    break
                if (
                    "StateChanged" in line
                    or "PropertiesChanged" in line
                    or "PrimaryConnection" in line
                    or "ActiveConnections" in line
                ):
                    if not network_ok(cfg):
                        trigger_stop("preempted:off_lan")
                        break
        except OSError:
            pass

    def watch_memory() -> None:
        thresh = float(cfg.get("preempt_below_mem_mb") or 0)
        if thresh <= 0:
            return
        meminfo_path = str(cfg.get("meminfo_path") or "/proc/meminfo")
        poll_sec = float(cfg.get("mem_poll_sec") or 1.0)
        # Small per-job stagger so on multi-job hosts one VM yields first before all yield.
        jid = str(cfg.get("job_id") or "")
        stagger = (sum(ord(c) for c in jid) % 3) * (poll_sec * 0.5) if poll_sec >= 0.5 else 0.0
        below_count = 0
        while not stop_event.is_set():
            avail = mem_available_mb(meminfo_path)
            if avail is not None and avail < thresh:
                below_count += 1
                if avail < (thresh * 0.5) or below_count >= 2:
                    if stagger > 0 and avail >= (thresh * 0.5):
                        if stop_event.wait(stagger):
                            break
                        avail2 = mem_available_mb(meminfo_path)
                        if avail2 is not None and avail2 >= thresh:
                            below_count = 0
                            continue
                    trigger_stop("preempted:low_memory")
                    break
            else:
                below_count = 0
            stop_event.wait(poll_sec)

    if cfg.get("stop_on_battery"):
        threading.Thread(target=watch_upower, daemon=True).start()
    if cfg.get("allowed_gateways") or cfg.get("allowed_subnets") or cfg.get("allowed_connections"):
        threading.Thread(target=watch_nm, daemon=True).start()
    if float(cfg.get("preempt_below_mem_mb") or 0) > 0:
        threading.Thread(target=watch_memory, daemon=True).start()

    start_ts = time.monotonic()
    timeout_sec = float(cfg.get("timeout_sec", 3600))
    boot_timeout_sec = float(cfg.get("boot_timeout_sec", 300))
    saw_output = not enforce_boot_timeout
    job_log = run_dir / "job.log"
    console_log = run_dir / "console.log"

    try:
        while proc.poll() is None:
            elapsed = time.monotonic() - start_ts
            if not saw_output:
                if (job_log.exists() and job_log.stat().st_size > 0) or (
                    console_log.exists() and console_log.stat().st_size > 0
                ):
                    saw_output = True
                elif elapsed >= boot_timeout_sec:
                    trigger_stop("timed_out:boot")
                    break
            if elapsed >= timeout_sec:
                trigger_stop("timed_out:wall")
                break
            time.sleep(0.25)
        rc = proc.wait()
    finally:
        stop_event.set()
        for w in watchers:
            try:
                w.terminate()
            except OSError:
                pass

    with reason_lock:
        return rc, (stop_reason[0] if stop_reason else None)


def _run_container(cfg: dict, run_dir: Path) -> int:
    job_log = run_dir / "job.log"
    err_log = run_dir / "qemu.stderr"
    job_log.write_bytes(b"")
    cname = f"cells-job-{cfg['job_id']}"
    pbase = _podman_base(run_dir)
    keep_ctr = bool(cfg.get("cache_publish"))

    work_dir = run_dir / "work"
    work_dir.mkdir(parents=True, exist_ok=True)
    inputs_dir: Path | None = None
    if cfg.get("inputs_tar"):
        inputs_dir = run_dir / "inputs"
        safe_extract_tar(run_dir / cfg["inputs_tar"], inputs_dir)
    artifacts_dir: Path | None = None
    if cfg.get("outputs_enabled"):
        artifacts_dir = run_dir / "artifacts"
        artifacts_dir.mkdir(parents=True, exist_ok=True)

    with err_log.open("ab") as err_file:
        # Remove any stale container with the same name
        subprocess.run(pbase + ["rm", "-f", cname], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if cfg.get("podman_cmd"):
            cmd = list(cfg["podman_cmd"])
        else:
            image_ref = _prepare_container_image(cfg, run_dir, pbase, err_file)
            cmd = pbase + [
                "run",
                "--name",
                cname,
                "--init",
                "--cgroups=disabled",
                "--security-opt",
                "label=disable",
                "--workdir",
                cfg.get("container_workdir", "/work"),
            ]
            if not keep_ctr:
                cmd.append("--rm")
            if cfg.get("network") != "internet":
                cmd.append("--network=none")
            cmd += ["-v", f"{work_dir}:/work"]
            if inputs_dir is not None:
                cmd += ["-v", f"{inputs_dir}:/run/job/inputs:ro"]
            if artifacts_dir is not None:
                cmd += ["-v", f"{artifacts_dir}:/job/artifacts"]
            for k, v in sorted((cfg.get("container_env") or {}).items()):
                cmd += ["-e", f"{k}={v}"]
            cmd.append(image_ref)
            cmd.extend(cfg["container_command"])

        with job_log.open("ab") as log_f:
            proc = subprocess.Popen(
                cmd,
                cwd=run_dir,
                stdin=subprocess.DEVNULL,
                stdout=log_f,
                stderr=subprocess.STDOUT,
            )
            write_state(run_dir, f"running:{proc.pid}")
            rc, reason = _run_with_watchers(
                cfg,
                run_dir,
                proc,
                enforce_boot_timeout=False,
                on_stop_cb=lambda: subprocess.run(
                    pbase + ["rm", "-f", cname],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=10,
                ),
            )

        try:
            if reason:
                if reason.startswith("preempted:"):
                    return PREEMPT_EXIT
                if reason.startswith("timed_out:"):
                    return TIMEOUT_EXIT
                return 143
            if rc == 0:
                if artifacts_dir is not None:
                    pack_dir_to_tar(artifacts_dir, run_dir / "outputs.tar")
                if keep_ctr:
                    pub_tag = f"localhost/cells-pub-{cfg['job_id']}"
                    subprocess.run(pbase + ["commit", "-q", cname, pub_tag], check=True, stdout=err_file, stderr=err_file)
                    subprocess.run(
                        pbase + ["save", "-q", "--format", "oci-archive", "-o", str(run_dir / "overlay.oci.tar"), pub_tag],
                        check=True,
                        stdout=err_file,
                        stderr=err_file,
                    )
                    subprocess.run(pbase + ["rmi", "-f", pub_tag], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            write_state(run_dir, f"container_exit:{rc}")
            return rc
        finally:
            subprocess.run(pbase + ["rm", "-f", cname], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def main() -> int:
    arg = Path(sys.argv[1])
    if arg.is_dir():
        run_dir = arg
        cfg_path = run_dir / "runner-config.json"
    else:
        cfg_path = arg
        run_dir = cfg_path.parent
    cfg = json.loads(cfg_path.read_text(encoding="utf-8"))

    # Pre-start D-Bus & host memory policy gates (identical for VM and container runtimes)
    if cfg.get("stop_on_battery") and on_battery():
        write_state(run_dir, "preempted:battery")
        return PREEMPT_EXIT
    if not network_ok(cfg):
        write_state(run_dir, "preempted:off_lan")
        return PREEMPT_EXIT
    preempt_mem = float(cfg.get("preempt_below_mem_mb") or 0)
    if preempt_mem > 0:
        avail_mb = mem_available_mb(str(cfg.get("meminfo_path") or "/proc/meminfo"))
        if avail_mb is not None and avail_mb < preempt_mem:
            write_state(run_dir, "preempted:low_memory")
            return PREEMPT_EXIT

    if cfg.get("runtime") == "container":
        return _run_container(cfg, run_dir)

    # VM runtime (QEMU/KVM)
    backing = cfg.get("backing_relpath")
    disk_path = run_dir / "disk.qcow2"
    if backing and not disk_path.exists():
        subprocess.run(
            [
                "qemu-img",
                "create",
                "-q",
                "-f",
                "qcow2",
                "-F",
                "qcow2",
                "-b",
                backing,
                str(disk_path),
                f"{int(cfg['disk_gb'])}G",
            ],
            cwd=run_dir,
            check=True,
        )

    for fname in ("job.log", "console.log"):
        p = run_dir / fname
        if not p.exists():
            p.write_bytes(b"")
    if cfg.get("outputs_enabled"):
        p = run_dir / "outputs.tar"
        if not p.exists():
            p.write_bytes(b"")

    qemu_cmd = build_qemu_cmd(cfg, run_dir)
    with (run_dir / "qemu.stderr").open("ab") as err_file:
        proc = subprocess.Popen(
            qemu_cmd,
            cwd=run_dir,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=err_file,
        )
        write_state(run_dir, f"running:{proc.pid}")
        rc, reason = _run_with_watchers(cfg, run_dir, proc, enforce_boot_timeout=True)

    if reason:
        if reason.startswith("preempted:"):
            return PREEMPT_EXIT
        if reason.startswith("timed_out:"):
            return TIMEOUT_EXIT
        return 143
    write_state(run_dir, f"qemu_exit:{rc}")
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
'''


def write_runner_tree(run_dir: Path, config: dict[str, Any], qemu_cmd: list[str] | None = None) -> tuple[Path, Path]:
    run_dir.mkdir(parents=True, exist_ok=True)
    cfg = dict(config)
    if qemu_cmd is not None:
        cfg["qemu_cmd"] = qemu_cmd
    cfg_path = run_dir / "runner-config.json"
    cfg_path.write_text(json.dumps(cfg, indent=2), encoding="utf-8")
    runner = run_dir / "runner.py"
    runner.write_text(RUNNER_SOURCE, encoding="utf-8")
    runner.chmod(runner.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP)
    return runner, cfg_path
