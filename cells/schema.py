from __future__ import annotations

import re
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

JOB_ID_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
CACHE_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9._/-]{0,127}$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
OCI_REF_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._/:@-]{0,255}$")
ENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

ALLOWED_RUNTIMES = frozenset({"vm", "container"})
ALLOWED_NETWORKS = frozenset({"none", "internet"})
ALLOWED_FIRMWARES = frozenset({"bios", "uefi"})


class ValidationError(ValueError):
    pass


def _reject_unknown(data: dict[str, Any], allowed: set[str], where: str) -> None:
    if not isinstance(data, dict):
        raise ValidationError(f"{where}: expected table")
    extra = set(data) - allowed
    if extra:
        raise ValidationError(f"{where}: unknown keys: {sorted(extra)}")


def _safe_relpath(p: str, field_name: str) -> str:
    if not isinstance(p, str) or not p:
        raise ValidationError(f"{field_name}: must be a non-empty relative path")
    if p.startswith("/") or p.startswith("\\") or "\\" in p:
        raise ValidationError(f"{field_name}: invalid relative path {p!r}")
    parts = Path(p).parts
    if not parts or any(part in ("", ".", "..") for part in parts):
        raise ValidationError(f"{field_name}: invalid relative path {p!r}")
    return "/".join(parts)


def resolve_in_bundle(bundle: Path, rel: str, field_name: str = "path") -> Path:
    norm = _safe_relpath(rel, field_name)
    base = bundle.resolve()
    cur = bundle
    for part in Path(norm).parts:
        cur = cur / part
        if cur.is_symlink():
            raise ValidationError(f"{field_name}: symlink not allowed in bundle path: {rel!r}")
    target = cur.resolve()
    if target != base and not str(target).startswith(str(base) + "/"):
        raise ValidationError(f"{field_name}: path escapes bundle: {rel!r}")
    if not target.is_file():
        raise ValidationError(f"{field_name}: file not found in bundle: {rel!r}")
    return target


def validate_job_id(job_id: str) -> str:
    if not isinstance(job_id, str) or not JOB_ID_RE.match(job_id):
        raise ValidationError(f"job.id invalid: {job_id!r}")
    return job_id


def validate_cache_name(name: str, field_name: str = "cache") -> str:
    if (
        not isinstance(name, str)
        or ".." in name
        or "//" in name
        or name.endswith("/")
        or not CACHE_NAME_RE.match(name)
    ):
        raise ValidationError(f"{field_name} invalid: {name!r}")
    return name


def validate_oci_ref(ref: str, field_name: str = "image.from") -> str:
    if not isinstance(ref, str) or not ref or ".." in ref or not OCI_REF_RE.match(ref):
        raise ValidationError(f"{field_name}: invalid OCI image ref {ref!r}")
    return ref


def _int_field(tbl: dict[str, Any], key: str, default: int, *, minimum: int, maximum: int | None = None) -> int:
    val = tbl.get(key, default)
    if isinstance(val, bool) or not isinstance(val, int):
        raise ValidationError(f"{key}: expected integer, got {val!r}")
    if val < minimum:
        raise ValidationError(f"{key}: must be >= {minimum}, got {val}")
    if maximum is not None and val > maximum:
        raise ValidationError(f"{key}: must be <= {maximum}, got {val}")
    return val


@dataclass
class JobManifest:
    id: str | None
    project: str
    priority: int
    timeout_sec: int
    boot_timeout_sec: int
    max_preemptions: int
    after: list[str]
    needs_outputs: list[str]
    vcpus: int
    memory_mb: int
    disk_gb: int
    runtime: str
    need: list[str]
    avoid_production: bool | str
    image_from: str
    seed_iso: str | None
    user_data: str | None
    inputs_iso: str | None
    network: str
    firmware: str
    outputs_enabled: bool
    cache_publish: str | None
    keep_layers: bool
    min_vcpus: int | None = None
    container_command: list[str] | None = None
    container_workdir: str = "/work"
    container_env: dict[str, str] = field(default_factory=dict)
    inputs_tar: str | None = None
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    @property
    def effective_min_vcpus(self) -> int:
        return self.min_vcpus if self.min_vcpus is not None else self.vcpus

    def referenced_files(self) -> list[str]:
        files: list[str] = []
        if not (
            self.image_from.startswith("cache:")
            or self.image_from.startswith("blob:")
            or self.image_from.startswith("oci:")
        ):
            files.append(self.image_from)
        if self.seed_iso:
            files.append(self.seed_iso)
        if self.user_data:
            files.append(self.user_data)
        if self.inputs_iso:
            files.append(self.inputs_iso)
        if self.inputs_tar:
            files.append(self.inputs_tar)
        return files

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "project": self.project,
            "priority": self.priority,
            "timeout_sec": self.timeout_sec,
            "boot_timeout_sec": self.boot_timeout_sec,
            "max_preemptions": self.max_preemptions,
            "after": list(self.after),
            "needs_outputs": list(self.needs_outputs),
            "vcpus": self.vcpus,
            "min_vcpus": self.effective_min_vcpus,
            "memory_mb": self.memory_mb,
            "disk_gb": self.disk_gb,
            "runtime": self.runtime,
            "need": list(self.need),
            "avoid_production": self.avoid_production,
            "image_from": self.image_from,
            "seed_iso": self.seed_iso,
            "user_data": self.user_data,
            "inputs_iso": self.inputs_iso,
            "network": self.network,
            "firmware": self.firmware,
            "outputs_enabled": self.outputs_enabled,
            "cache_publish": self.cache_publish,
            "keep_layers": self.keep_layers,
            "container_command": list(self.container_command) if self.container_command is not None else None,
            "container_workdir": self.container_workdir,
            "container_env": dict(self.container_env),
            "inputs_tar": self.inputs_tar,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> JobManifest:
        return cls(
            id=d.get("id"),
            project=str(d["project"]),
            priority=int(d["priority"]),
            timeout_sec=int(d["timeout_sec"]),
            boot_timeout_sec=int(d["boot_timeout_sec"]),
            max_preemptions=int(d["max_preemptions"]),
            after=list(d.get("after", [])),
            needs_outputs=list(d.get("needs_outputs", [])),
            vcpus=int(d["vcpus"]),
            min_vcpus=int(d["min_vcpus"]) if d.get("min_vcpus") is not None else int(d["vcpus"]),
            memory_mb=int(d["memory_mb"]),
            disk_gb=int(d["disk_gb"]),
            runtime=str(d["runtime"]),
            need=list(d.get("need", ["podman" if d.get("runtime") == "container" else "kvm"])),
            avoid_production=d.get("avoid_production", True)
            if d.get("avoid_production") == "prefer"
            else bool(d.get("avoid_production", True)),
            image_from=str(d["image_from"]),
            seed_iso=d.get("seed_iso"),
            user_data=d.get("user_data"),
            inputs_iso=d.get("inputs_iso"),
            network=str(d.get("network", "none")),
            firmware=str(d.get("firmware", "bios")),
            outputs_enabled=bool(d.get("outputs_enabled", False)),
            cache_publish=d.get("cache_publish"),
            keep_layers=bool(d.get("keep_layers", True)),
            container_command=list(d["container_command"]) if d.get("container_command") is not None else None,
            container_workdir=str(d.get("container_workdir", "/work")),
            container_env=dict(d.get("container_env") or {}),
            inputs_tar=d.get("inputs_tar"),
            raw={},
        )


def parse_job_toml(data: bytes | str, *, bundle_dir: Path | None = None) -> JobManifest:
    try:
        raw = tomllib.loads(data.decode("utf-8") if isinstance(data, bytes) else data)
    except (UnicodeDecodeError, tomllib.TOMLDecodeError) as e:
        raise ValidationError(f"invalid TOML: {e}") from e

    _reject_unknown(
        raw,
        {"job", "resources", "requirements", "image", "vm", "container", "outputs", "cache"},
        "job.toml",
    )

    job = raw.get("job", {})
    _reject_unknown(
        job,
        {
            "id",
            "project",
            "priority",
            "timeout_sec",
            "boot_timeout_sec",
            "max_preemptions",
            "after",
            "needs_outputs",
        },
        "job",
    )

    res = raw.get("resources", {})
    _reject_unknown(res, {"vcpus", "min_vcpus", "memory_mb", "disk_gb"}, "resources")

    req = raw.get("requirements", {})
    _reject_unknown(req, {"runtime", "need", "avoid_production"}, "requirements")

    image = raw.get("image", {})
    _reject_unknown(image, {"from"}, "image")

    out = raw.get("outputs", {})
    _reject_unknown(out, {"enabled"}, "outputs")

    cache = raw.get("cache", {})
    _reject_unknown(cache, {"publish", "keep_layers"}, "cache")

    job_id = job.get("id")
    if job_id is not None:
        job_id = validate_job_id(job_id)

    after_raw = job.get("after", [])
    if not isinstance(after_raw, list) or not all(isinstance(x, str) for x in after_raw):
        raise ValidationError("job.after must be a list of job IDs")
    after = [validate_job_id(x) for x in after_raw]

    needs_raw = job.get("needs_outputs", [])
    if not isinstance(needs_raw, list) or not all(isinstance(x, str) for x in needs_raw):
        raise ValidationError("job.needs_outputs must be a list of job IDs")
    needs = [validate_job_id(x) for x in needs_raw]
    if set(needs) - set(after):
        raise ValidationError("job.needs_outputs must be a subset of job.after")

    vcpus = _int_field(res, "vcpus", 1, minimum=1, maximum=128)
    min_vcpus = _int_field(res, "min_vcpus", vcpus, minimum=1, maximum=vcpus)
    memory_mb = _int_field(res, "memory_mb", 1024, minimum=256, maximum=524288)
    disk_gb = _int_field(res, "disk_gb", 8, minimum=1, maximum=2048)

    runtime = req.get("runtime", "vm")
    if runtime not in ALLOWED_RUNTIMES:
        raise ValidationError(f"requirements.runtime must be one of {sorted(ALLOWED_RUNTIMES)}, got {runtime!r}")

    default_need = ["podman"] if runtime == "container" else ["kvm"]
    need_raw = req.get("need", default_need)
    if not isinstance(need_raw, list) or not all(isinstance(x, str) and x for x in need_raw):
        raise ValidationError("requirements.need must be a list of capability strings")
    avoid_production = req.get("avoid_production", True)
    if not (isinstance(avoid_production, bool) or avoid_production == "prefer"):
        raise ValidationError("requirements.avoid_production must be true, false, or 'prefer'")

    image_from = image.get("from")
    if not isinstance(image_from, str) or not image_from:
        raise ValidationError("image.from is required")
    if image_from.startswith("cache:"):
        validate_cache_name(image_from[6:], "image.from")
    elif image_from.startswith("blob:"):
        if not SHA256_RE.match(image_from[5:]):
            raise ValidationError(f"image.from invalid blob sha256: {image_from!r}")
    elif image_from.startswith("oci:"):
        if runtime != "container":
            raise ValidationError("image.from 'oci:' is only valid for runtime = 'container'")
        validate_oci_ref(image_from[4:], "image.from")
    else:
        image_from = _safe_relpath(image_from, "image.from")

    seed: str | None = None
    udata: str | None = None
    inputs_iso: str | None = None
    network = "none"
    firmware = "bios"
    container_command: list[str] | None = None
    container_workdir = "/work"
    container_env: dict[str, str] = {}
    inputs_tar: str | None = None

    if runtime == "vm":
        if "container" in raw:
            raise ValidationError("[container] is not allowed when requirements.runtime = 'vm'")
        vm = raw.get("vm", {})
        _reject_unknown(vm, {"seed_iso", "user_data", "inputs_iso", "network", "firmware"}, "vm")
        seed = vm.get("seed_iso")
        udata = vm.get("user_data")
        inputs_iso = vm.get("inputs_iso")
        if seed is not None:
            seed = _safe_relpath(seed, "vm.seed_iso")
        if udata is not None:
            udata = _safe_relpath(udata, "vm.user_data")
        if inputs_iso is not None:
            inputs_iso = _safe_relpath(inputs_iso, "vm.inputs_iso")
        if seed and udata:
            raise ValidationError("vm.seed_iso and vm.user_data are mutually exclusive")
        network = vm.get("network", "none")
        if network not in ALLOWED_NETWORKS:
            raise ValidationError(f"vm.network must be one of {sorted(ALLOWED_NETWORKS)}, got {network!r}")
        firmware = vm.get("firmware", "bios")
        if firmware not in ALLOWED_FIRMWARES:
            raise ValidationError(f"vm.firmware must be one of {sorted(ALLOWED_FIRMWARES)}, got {firmware!r}")
    else:
        if "vm" in raw:
            raise ValidationError("[vm] is not allowed when requirements.runtime = 'container'")
        ctr = raw.get("container", {})
        _reject_unknown(ctr, {"command", "workdir", "env", "inputs_tar", "network"}, "container")
        cmd = ctr.get("command")
        if not isinstance(cmd, list) or not cmd or not all(isinstance(x, str) and x for x in cmd):
            raise ValidationError("container.command must be a non-empty list of strings")
        container_command = list(cmd)
        wd = ctr.get("workdir", "/work")
        if not isinstance(wd, str) or not wd.startswith("/") or ".." in Path(wd).parts:
            raise ValidationError(f"container.workdir invalid: {wd!r}")
        container_workdir = wd
        env_raw = ctr.get("env", {})
        if not isinstance(env_raw, dict):
            raise ValidationError("container.env must be a table of string values")
        for k, v in env_raw.items():
            if not isinstance(k, str) or not ENV_KEY_RE.match(k):
                raise ValidationError(f"container.env invalid variable name: {k!r}")
            if not isinstance(v, str):
                raise ValidationError(f"container.env[{k!r}] must be a string")
            container_env[k] = v
        it = ctr.get("inputs_tar")
        if it is not None:
            inputs_tar = _safe_relpath(it, "container.inputs_tar")
        network = ctr.get("network", "none")
        if network not in ALLOWED_NETWORKS:
            raise ValidationError(f"container.network must be one of {sorted(ALLOWED_NETWORKS)}, got {network!r}")

    outputs_enabled = out.get("enabled", False)
    if not isinstance(outputs_enabled, bool):
        raise ValidationError("outputs.enabled must be boolean")

    publish = cache.get("publish")
    if publish is not None:
        publish = validate_cache_name(publish, "cache.publish")
    keep_layers = cache.get("keep_layers", True)
    if not isinstance(keep_layers, bool):
        raise ValidationError("cache.keep_layers must be boolean")

    if bundle_dir is not None:
        if not (
            image_from.startswith("cache:")
            or image_from.startswith("blob:")
            or image_from.startswith("oci:")
        ):
            resolve_in_bundle(bundle_dir, image_from, "image.from")
        if seed:
            resolve_in_bundle(bundle_dir, seed, "vm.seed_iso")
        if udata:
            resolve_in_bundle(bundle_dir, udata, "vm.user_data")
        if inputs_iso:
            resolve_in_bundle(bundle_dir, inputs_iso, "vm.inputs_iso")
        if inputs_tar:
            resolve_in_bundle(bundle_dir, inputs_tar, "container.inputs_tar")

    return JobManifest(
        id=job_id,
        project=str(job.get("project", "default")),
        priority=_int_field(job, "priority", 50, minimum=-1000, maximum=1000),
        timeout_sec=_int_field(job, "timeout_sec", 3600, minimum=1, maximum=28800),
        boot_timeout_sec=_int_field(job, "boot_timeout_sec", 300, minimum=1, maximum=28800),
        max_preemptions=_int_field(job, "max_preemptions", 3, minimum=0, maximum=50),
        after=after,
        needs_outputs=needs,
        vcpus=vcpus,
        min_vcpus=min_vcpus,
        memory_mb=memory_mb,
        disk_gb=disk_gb,
        runtime=runtime,
        need=list(need_raw),
        avoid_production=avoid_production,
        image_from=image_from,
        seed_iso=seed,
        user_data=udata,
        inputs_iso=inputs_iso,
        network=network,
        firmware=firmware,
        outputs_enabled=outputs_enabled,
        cache_publish=publish,
        keep_layers=keep_layers,
        container_command=container_command,
        container_workdir=container_workdir,
        container_env=container_env,
        inputs_tar=inputs_tar,
        raw=raw,
    )


@dataclass
class HostConfig:
    name: str
    transport: str
    ssh_host: str | None
    user: str
    spool: str
    capabilities: list[str]
    placement_weight: int
    max_jobs: int
    max_vcpus: int
    max_memory_mb: int
    reserve_mem_mb: int
    reserve_disk_gb: int
    avoid_production_ok: bool
    stop_on_battery: bool
    allowed_gateways: list[str]
    allowed_subnets: list[str]
    allowed_connections: list[str]
    cgroup_cpu_weight: int
    cgroup_swap_max_mb: int
    oom_score_adj: int
    preempt_below_mem_mb: int = 0

    def to_public_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "transport": self.transport,
            "ssh_host": self.ssh_host,
            "user": self.user,
            "spool": self.spool,
            "capabilities": list(self.capabilities),
            "placement_weight": self.placement_weight,
            "max_jobs": self.max_jobs,
            "max_vcpus": self.max_vcpus,
            "max_memory_mb": self.max_memory_mb,
            "reserve_mem_mb": self.reserve_mem_mb,
            "reserve_disk_gb": self.reserve_disk_gb,
            "avoid_production_ok": self.avoid_production_ok,
            "stop_on_battery": self.stop_on_battery,
            "allowed_gateways": list(self.allowed_gateways),
            "allowed_subnets": list(self.allowed_subnets),
            "allowed_connections": list(self.allowed_connections),
            "cgroup_cpu_weight": self.cgroup_cpu_weight,
            "cgroup_swap_max_mb": self.cgroup_swap_max_mb,
            "oom_score_adj": self.oom_score_adj,
            "preempt_below_mem_mb": self.preempt_below_mem_mb,
        }


def load_hosts(path: Path) -> list[HostConfig]:
    data = tomllib.loads(path.read_text(encoding="utf-8"))
    hosts: list[HostConfig] = []
    seen: set[str] = set()
    for h in data.get("hosts", []):
        name = str(h["name"])
        if name in seen:
            raise ValidationError(f"duplicate host name: {name!r}")
        seen.add(name)
        transport = str(h.get("transport", "ssh"))
        if transport not in ("local", "ssh"):
            raise ValidationError(f"host {name}: invalid transport {transport!r}")
        ssh_host = str(h["ssh_host"]) if h.get("ssh_host") else None
        if transport == "ssh" and not ssh_host:
            raise ValidationError(f"host {name}: ssh_host is required for ssh transport")
        hosts.append(
            HostConfig(
                name=name,
                transport=transport,
                ssh_host=ssh_host,
                user=str(h.get("user", "cells")),
                spool=str(h.get("spool", "~/.cache/cells")),
                capabilities=list(h.get("capabilities", ["kvm"])),
                placement_weight=int(h.get("placement_weight", 50)),
                max_jobs=int(h.get("max_jobs", 1)),
                max_vcpus=int(h.get("max_vcpus", 8)),
                max_memory_mb=int(h.get("max_memory_mb", 8192)),
                reserve_mem_mb=int(h.get("reserve_mem_mb", 4096)),
                reserve_disk_gb=int(h.get("reserve_disk_gb", 20)),
                avoid_production_ok=bool(h.get("avoid_production_ok", True)),
                stop_on_battery=bool(h.get("stop_on_battery", False)),
                allowed_gateways=list(h.get("allowed_gateways", [])),
                allowed_subnets=list(h.get("allowed_subnets", [])),
                allowed_connections=list(h.get("allowed_connections", [])),
                cgroup_cpu_weight=int(h.get("cgroup_cpu_weight", 30)),
                cgroup_swap_max_mb=int(h.get("cgroup_swap_max_mb", 1024)),
                oom_score_adj=int(h.get("oom_score_adj", 900)),
                preempt_below_mem_mb=int(h.get("preempt_below_mem_mb", 0)),
            )
        )
    return hosts
