from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

from cells.db import Database
from cells.schema import HostConfig, JobManifest


@dataclass
class ActiveJob:
    job_id: str
    vcpus: int
    memory_mb: int
    current_mem_mb: float


def unfaulted_mem_mb(active: list[ActiveJob]) -> float:
    return sum(max(0.0, a.memory_mb - a.current_mem_mb) for a in active)


def effective_mem_available(mem_available_mb: float, active: list[ActiveJob]) -> float:
    return mem_available_mb - unfaulted_mem_mb(active)


def _host_online_for_job(host: HostConfig, probe: dict[str, Any], job: JobManifest, *, paused: bool) -> bool:
    """True if host is reachable, unpaused, passes battery/LAN policy, and has required capabilities."""
    if paused or probe.get("unreachable") or not probe.get("reachable", True):
        return False
    for need in job.need:
        if need not in host.capabilities:
            return False
    if host.stop_on_battery and probe.get("on_battery"):
        return False
    if (host.allowed_gateways or host.allowed_subnets or host.allowed_connections) and not probe.get(
        "network_ok", True
    ):
        return False
    return True


def assigned_vcpus_for(host: HostConfig, active: list[ActiveJob], job: JobManifest) -> int:
    avail = host.max_vcpus - sum(a.vcpus for a in active)
    return min(job.vcpus, max(0, avail))


def admit_job(
    host: HostConfig,
    probe: dict[str, Any],
    active: list[ActiveJob],
    job: JobManifest,
    *,
    paused: bool,
    allow_production_fallback: bool = False,
) -> tuple[bool, str]:
    if paused:
        return False, "paused"
    if probe.get("unreachable") or not probe.get("reachable", True):
        return False, "unreachable"
    for need in job.need:
        if need not in host.capabilities:
            return False, f"missing_capability:{need}"
    if not host.avoid_production_ok:
        if job.avoid_production is True:
            return False, "avoid_production"
        if job.avoid_production == "prefer" and not allow_production_fallback:
            return False, "avoid_production_prefer"
    if host.stop_on_battery and probe.get("on_battery"):
        return False, "on_battery"
    if (host.allowed_gateways or host.allowed_subnets or host.allowed_connections) and not probe.get(
        "network_ok", True
    ):
        return False, "network"
    if len(active) >= host.max_jobs:
        return False, "max_jobs"
    avail_vcpus = host.max_vcpus - sum(a.vcpus for a in active)
    if avail_vcpus < job.effective_min_vcpus:
        return False, "max_vcpus"
    if sum(a.memory_mb for a in active) + job.memory_mb > host.max_memory_mb:
        return False, "max_memory_mb"
    eff = effective_mem_available(float(probe.get("mem_available_mb", 0.0)), active)
    if eff < job.memory_mb + host.reserve_mem_mb:
        return False, "mem_available"
    if float(probe.get("spool_free_gb", 0.0)) < job.disk_gb + host.reserve_disk_gb:
        return False, "disk"
    return True, "ok"


def score_host(
    host: HostConfig,
    probe: dict[str, Any],
    active: list[ActiveJob],
    *,
    cache_hit: bool,
    clamped_vcpus: bool = False,
) -> float:
    """Higher score is better: favors higher placement_weight, full vCPUs, warm cache, more free RAM, lower CPU pressure (or load1 fallback)."""
    score = float(host.placement_weight) * 10.0
    eff_gb = max(0.0, effective_mem_available(float(probe.get("mem_available_mb", 0.0)), active) / 1024.0)
    score += min(eff_gb, 32.0)
    cpu_psi = probe.get("cpu_pressure_avg60")
    if cpu_psi is not None:
        score -= min(float(cpu_psi) * 0.3, 30.0)
    else:
        score -= min(float(probe.get("load1", 0.0)) * 3.0, 30.0)
    if cache_hit:
        score += 25.0
    if clamped_vcpus:
        score -= 100.0
    return score


def pick_host(
    hosts: list[HostConfig],
    db: Database,
    probes: dict[str, dict[str, Any]],
    job: JobManifest,
    active_by_host: dict[str, list[ActiveJob]],
    *,
    image_sha: str | None = None,
    cooldown_until: dict[str, float] | None = None,
) -> HostConfig | None:
    choice = pick_host_with_vcpus(
        hosts,
        db,
        probes,
        job,
        active_by_host,
        image_sha=image_sha,
        cooldown_until=cooldown_until,
    )
    return choice[0] if choice else None


def pick_host_with_vcpus(
    hosts: list[HostConfig],
    db: Database,
    probes: dict[str, dict[str, Any]],
    job: JobManifest,
    active_by_host: dict[str, list[ActiveJob]],
    *,
    image_sha: str | None = None,
    cooldown_until: dict[str, float] | None = None,
) -> tuple[HostConfig, int] | None:
    now = time.monotonic()
    cooldowns = cooldown_until or {}

    # For avoid_production = "prefer", allow fallback to production hosts ONLY when
    # zero non-production hosts are online/eligible in the fleet.
    any_non_prod_online = False
    if job.avoid_production == "prefer":
        for h in hosts:
            if not h.avoid_production_ok:
                continue
            paused, _ = db.worker_paused(h.name)
            probe = probes.get(h.name, {"reachable": False, "unreachable": True})
            if _host_online_for_job(h, probe, job, paused=paused):
                any_non_prod_online = True
                break
    allow_fallback = job.avoid_production == "prefer" and not any_non_prod_online

    best: tuple[float, HostConfig, int] | None = None
    for h in hosts:
        if cooldowns.get(h.name, 0.0) > now:
            continue
        paused, _hard = db.worker_paused(h.name)
        probe = probes.get(h.name, {"reachable": False, "unreachable": True})
        active = active_by_host.get(h.name, [])
        ok, _ = admit_job(
            h,
            probe,
            active,
            job,
            paused=paused,
            allow_production_fallback=allow_fallback,
        )
        if not ok:
            continue
        assigned_vcpus = assigned_vcpus_for(h, active, job)
        cached = set(probe.get("cached_images") or [])
        cache_hit = bool(image_sha and image_sha in cached)
        sc = score_host(
            h,
            probe,
            active,
            cache_hit=cache_hit,
            clamped_vcpus=assigned_vcpus < job.vcpus,
        )
        if best is None or sc > best[0]:
            best = (sc, h, assigned_vcpus)
    return (best[1], best[2]) if best else None


def handle_preemption(db: Database, job_id: str, manifest: JobManifest, reason: str) -> str:
    n = db.increment_preemptions(job_id)
    if n > manifest.max_preemptions:
        db.update_job_state(job_id, "failed", host=None, reason="preemption_limit")
        db.cascade_fail_dependents(job_id)
        return "failed"
    db.update_job_state(job_id, "queued", host=None, reason=reason)
    return "queued"
