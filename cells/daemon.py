from __future__ import annotations

import argparse
from concurrent.futures import Future, ThreadPoolExecutor
import os
import shutil
import signal
import sys
import threading
import time
from pathlib import Path
from typing import Any

from cells.api import CellsAPI, UnixHTTPServer, serve_unix
from cells.cache import layer_chain, publish_oci_archive, publish_overlay, resolve_cache_ref, touch_layer
from cells.db import Database
from cells.iso import build_cidata_iso, build_inputs_iso_with_outputs, build_inputs_tar_with_outputs
from cells.paths import CellsPaths
from cells.remote_runner import parse_exit_sentinel
from cells.schema import HostConfig, JobManifest, load_hosts
from cells.scheduler import ActiveJob, handle_preemption, pick_host_with_vcpus, unfaulted_mem_mb
from cells.worker import WorkerTransport


class CellsDaemon:
    def __init__(
        self,
        paths: CellsPaths,
        hosts_path: Path,
        *,
        sock: Path,
        web_sock: Path | None = None,
        ssh_key: Path | None = None,
        transport: WorkerTransport | None = None,
        tick_interval: float = 2.0,
        sample_interval: float = 10.0,
        async_ops: bool = True,
    ):
        self.paths = paths
        self.db = Database(paths)
        self.hosts: list[HostConfig] = load_hosts(hosts_path)
        self.host_by_name: dict[str, HostConfig] = {h.name: h for h in self.hosts}
        self.transport = transport or WorkerTransport(paths, ssh_key=ssh_key)
        self.sock = sock
        self.web_sock = web_sock
        self.tick_interval = tick_interval
        self.sample_interval = sample_interval
        self.async_ops = async_ops

        self._stop = threading.Event()
        self._wake = threading.Event()
        self._op_lock = threading.RLock()
        self._probes: dict[str, dict[str, Any]] = {}
        self._last_sample_ts: dict[str, float] = {}
        self._cooldown_until: dict[str, float] = {}
        self._assigned_vcpus: dict[str, int] = {}
        self._launched_at: dict[str, float] = {}
        self._unreachable_backoff: dict[str, float] = {}
        self._unreachable_next: dict[str, float] = {}
        self._inflight_stage: set[str] = set()
        self._inflight_collect: set[str] = set()
        self._futures: set[Future[Any]] = set()
        self._pool = ThreadPoolExecutor(
            max_workers=max(8, len(self.hosts) * 4),
            thread_name_prefix="cells-io",
        )
        self._http: UnixHTTPServer | None = None
        self._web_http: UnixHTTPServer | None = None

        self.api = CellsAPI(
            paths,
            self.db,
            hosts=self.hosts,
            probes_provider=lambda: dict(self._probes),
            on_change=self.wake,
            on_cancel=self.cancel_active_job,
            on_hard_pause=self.hard_pause_host,
        )

    def wake(self) -> None:
        self._wake.set()

    def _submit_bg(self, fn: Any, *args: Any, **kwargs: Any) -> None:
        if not self.async_ops:
            fn(*args, **kwargs)
            return
        fut = self._pool.submit(fn, *args, **kwargs)
        with self._op_lock:
            self._futures.add(fut)

        def _done(f: Future[Any]) -> None:
            with self._op_lock:
                self._futures.discard(f)
            try:
                f.result()
            except Exception as e:
                print(f"[cells] background op error: {e}", file=sys.stderr, flush=True)

        fut.add_done_callback(_done)

    def wait_inflight(self, timeout: float = 30.0) -> None:
        """Wait for all in-flight background staging/collecting tasks to finish (used by tests & shutdown)."""
        deadline = time.monotonic() + timeout
        while True:
            with self._op_lock:
                pending = list(self._futures)
            if not pending:
                return
            rem = max(0.01, deadline - time.monotonic())
            for f in pending:
                f.result(timeout=rem)
            if time.monotonic() >= deadline:
                return

    def _active_by_host(self, probes: dict[str, dict[str, Any]]) -> dict[str, list[ActiveJob]]:
        by_host: dict[str, list[ActiveJob]] = {h.name: [] for h in self.hosts}
        active_rows = self.db.active_jobs()
        active_ids = {r["id"] for r in active_rows}
        for stale in list(self._assigned_vcpus):
            if stale not in active_ids:
                self._assigned_vcpus.pop(stale, None)
        for stale in list(self._launched_at):
            if stale not in active_ids:
                self._launched_at.pop(stale, None)
        for row in active_rows:
            # Collecting jobs have already exited on the worker and freed their CPU/RAM slot.
            if row.get("state") == "collecting":
                continue
            hname = row.get("host")
            if not hname:
                continue
            m = row.get("manifest") or {}
            units = (probes.get(hname) or {}).get("units") or {}
            uinfo = units.get(f"cells-job-{row['id']}.service") or {}
            cur_mb = float(uinfo.get("memory_current_mb", 0.0))
            host_cfg = self.host_by_name.get(hname)
            raw_vcpus = int(m.get("vcpus", 1))
            default_vcpus = min(raw_vcpus, host_cfg.max_vcpus) if host_cfg else raw_vcpus
            assigned = self._assigned_vcpus.get(row["id"], default_vcpus)
            by_host.setdefault(hname, []).append(
                ActiveJob(
                    job_id=row["id"],
                    vcpus=assigned,
                    memory_mb=int(m.get("memory_mb", 0)),
                    current_mem_mb=cur_mb,
                )
            )
        return by_host

    def _probe_hosts(self, host_names: list[str], *, force: bool = False) -> dict[str, dict[str, Any]]:
        now = time.monotonic()
        hosts_to_probe: list[HostConfig] = []
        with self._op_lock:
            active_by_host = self._active_by_host(self._probes)
            for name in host_names:
                host = self.host_by_name.get(name)
                if not host:
                    continue
                has_active = bool(active_by_host.get(name))
                if not force and not has_active and self._unreachable_next.get(name, 0.0) > now:
                    continue
                hosts_to_probe.append(host)

        # Probe outside _op_lock (and in parallel when multiple hosts are due)
        results: dict[str, dict[str, Any]] = {}
        if len(hosts_to_probe) > 1 and self.async_ops:
            futs = {self._pool.submit(self.transport.probe, h): h.name for h in hosts_to_probe}
            for f, name in futs.items():
                try:
                    results[name] = f.result()
                except Exception as e:
                    results[name] = {"host": name, "reachable": False, "unreachable": True, "error": str(e)}
        else:
            for h in hosts_to_probe:
                try:
                    results[h.name] = self.transport.probe(h)
                except Exception as e:
                    results[h.name] = {"host": h.name, "reachable": False, "unreachable": True, "error": str(e)}

        now2 = time.monotonic()
        wall_now = time.time()
        with self._op_lock:
            for name, probe in results.items():
                self._probes[name] = probe
                if probe.get("reachable"):
                    self._unreachable_backoff.pop(name, None)
                    self._unreachable_next.pop(name, None)
                else:
                    backoff = min(self._unreachable_backoff.get(name, 5.0) * 2.0, 120.0)
                    self._unreachable_backoff[name] = backoff
                    self._unreachable_next[name] = now2 + backoff

                if force or (wall_now - self._last_sample_ts.get(name, 0.0)) >= self.sample_interval:
                    self._last_sample_ts[name] = wall_now
                    active_for_host = self._active_by_host(self._probes).get(name, [])
                    self.db.record_worker_sample(
                        {
                            "ts": wall_now,
                            "host": name,
                            "reachable": bool(probe.get("reachable")),
                            "mem_available_mb": probe.get("mem_available_mb"),
                            "unfaulted_mb": round(unfaulted_mem_mb(active_for_host), 2),
                            "load1": probe.get("load1"),
                            "spool_free_gb": probe.get("spool_free_gb"),
                            "active_jobs": len(active_for_host),
                            "on_battery": probe.get("on_battery"),
                            "network_ok": probe.get("network_ok"),
                        }
                    )
            return dict(self._probes)

    def _cleanup_staging(self) -> None:
        if not self.paths.staging.is_dir():
            return
        cutoff = time.time() - 3600
        for p in self.paths.staging.iterdir():
            try:
                if p.stat().st_mtime < cutoff:
                    if p.is_dir():
                        shutil.rmtree(p, ignore_errors=True)
                    else:
                        p.unlink(missing_ok=True)
            except OSError:
                pass

    def reconcile(self) -> None:
        """On startup: re-attach to running units, collect finished ones, requeue vanished ones."""
        with self._op_lock:
            self._cleanup_staging()
            active = self.db.active_jobs()
            if not active:
                return
            hosts_needed = sorted({j["host"] for j in active if j.get("host")})
        probe_started_at = time.monotonic()
        probes = self._probe_hosts(hosts_needed, force=True)
        with self._op_lock:
            for job in active:
                self._supervise_one(job, probes, probe_started_at=probe_started_at)

    def cancel_active_job(self, job_id: str) -> None:
        host: HostConfig | None = None
        with self._op_lock:
            job = self.db.get_job(job_id)
            if not job or job["state"] not in ("staging", "running", "collecting"):
                return
            hname = job.get("host")
            host = self.host_by_name.get(hname) if hname else None
            self.db.update_job_state(job_id, "canceled", reason="user_cancel")
            self.db.cascade_fail_dependents(job_id)
        if host:
            try:
                self.transport.cancel_unit(host, job_id)
                self.transport.sync_logs(host, job_id)
                self.transport.cleanup_run(host, job_id)
            except Exception:
                pass
        self.wake()

    def hard_pause_host(self, host_name: str) -> None:
        to_stop: list[tuple[HostConfig, str]] = []
        with self._op_lock:
            host = self.host_by_name.get(host_name)
            for job in self.db.active_jobs(host=host_name):
                jid = job["id"]
                manifest = JobManifest.from_dict(job["manifest"])
                if host:
                    to_stop.append((host, jid))
                handle_preemption(self.db, jid, manifest, "preempted:manual_pause")
        for host, jid in to_stop:
            try:
                self.transport.cancel_unit(host, jid)
                self.transport.sync_logs(host, jid)
                self.transport.cleanup_run(host, jid)
            except Exception:
                pass
        self.wake()

    def _supervise_one(
        self,
        job: dict[str, Any],
        probes: dict[str, dict[str, Any]],
        *,
        probe_started_at: float | None = None,
    ) -> None:
        """Called with self._op_lock held. Must not perform blocking SSH/rsync I/O."""
        jid = job["id"]
        if jid in self._inflight_stage or jid in self._inflight_collect:
            return
        # Re-read authoritative DB state so a job that finished/canceled/requeued
        # while _probe_hosts was running is never re-supervised or overwritten.
        fresh = self.db.get_job(jid)
        if not fresh or fresh["state"] not in ("staging", "running", "collecting"):
            return
        # Never judge a job against a probe snapshot that started before the job
        # finished staging and started its remote systemd unit.
        if probe_started_at is not None and self._launched_at.get(jid, 0.0) >= probe_started_at:
            return
        hname = fresh.get("host")
        manifest = JobManifest.from_dict(fresh["manifest"])
        if not hname or hname not in self.host_by_name:
            handle_preemption(self.db, jid, manifest, "preempted:unknown_host")
            return
        host = self.host_by_name[hname]
        probe = probes.get(hname) or {"reachable": False}
        if not probe.get("reachable"):
            self._cooldown_until[hname] = time.monotonic() + 30.0
            handle_preemption(self.db, jid, manifest, "preempted:host_unreachable")
            return

        unit_name = f"cells-job-{jid}.service"
        uinfo = (probe.get("units") or {}).get(unit_name)
        active_state = (uinfo or {}).get("active_state")

        if active_state in ("active", "activating", "reloading"):
            if fresh["state"] != "running":
                self.db.update_job_state(jid, "running", host=hname)
            return

        # Unit finished or vanished -> transition to collecting & finalize outside _op_lock
        self.db.update_job_state(jid, "collecting", host=host.name)
        self._inflight_collect.add(jid)
        self._submit_bg(self._do_finalize_job, fresh, manifest, host, uinfo)

    def _do_finalize_job(
        self,
        job: dict[str, Any],
        manifest: JobManifest,
        host: HostConfig,
        uinfo: dict[str, Any] | None,
    ) -> None:
        """Runs outside self._op_lock so log sync, output fetch, and cache publish never stall tick()."""
        jid = job["id"]
        try:
            try:
                self.transport.sync_logs(host, jid)
                rstate = self.transport.read_runner_state(host, jid)
            except Exception:
                with self._op_lock:
                    cur = self.db.get_job(jid)
                    if cur and cur["state"] == "collecting":
                        self._cooldown_until[host.name] = time.monotonic() + 30.0
                        handle_preemption(self.db, jid, manifest, "preempted:host_lost")
                return

            if rstate and rstate.startswith("preempted:"):
                self._safe_cleanup(host, jid)
                with self._op_lock:
                    cur = self.db.get_job(jid)
                    if cur and cur["state"] == "collecting":
                        self._cooldown_until[host.name] = time.monotonic() + 30.0
                        handle_preemption(self.db, jid, manifest, rstate)
                return

            if rstate and rstate.startswith("timed_out:"):
                self._safe_cleanup(host, jid)
                with self._op_lock:
                    cur = self.db.get_job(jid)
                    if cur and cur["state"] == "collecting":
                        self.db.update_job_state(jid, "timed_out", reason=rstate)
                        self.db.cascade_fail_dependents(jid)
                return

            if rstate is None and uinfo is None:
                self._safe_cleanup(host, jid)
                with self._op_lock:
                    cur = self.db.get_job(jid)
                    if cur and cur["state"] == "collecting":
                        self._cooldown_until[host.name] = time.monotonic() + 30.0
                        handle_preemption(self.db, jid, manifest, "preempted:unit_vanished")
                return

            store = self.paths.job_store(jid)
            job_log = (store / "job.log").read_bytes() if (store / "job.log").is_file() else b""
            console_log = (store / "console.log").read_bytes() if (store / "console.log").is_file() else b""

            if manifest.runtime == "container" and rstate and rstate.startswith("container_exit:"):
                try:
                    exit_code: int | None = int(rstate.split(":", 1)[1])
                except ValueError:
                    exit_code = None
            else:
                exit_code = parse_exit_sentinel(job_log, console_log)

            if exit_code == 0:
                try:
                    if manifest.outputs_enabled:
                        self.transport.collect_outputs(host, jid)
                    if manifest.cache_publish:
                        self._publish_job_overlay(job, manifest, host)
                except Exception as e:
                    self._safe_cleanup(host, jid)
                    with self._op_lock:
                        cur = self.db.get_job(jid)
                        if cur and cur["state"] == "collecting":
                            self.db.update_job_state(jid, "failed", exit_code=0, reason=f"collect_error:{e}")
                            self.db.cascade_fail_dependents(jid)
                    return
                self._safe_cleanup(host, jid)
                with self._op_lock:
                    cur = self.db.get_job(jid)
                    if cur and cur["state"] == "collecting":
                        self.db.update_job_state(jid, "succeeded", exit_code=0, reason="ok")
                return

            self._safe_cleanup(host, jid)
            if exit_code is not None:
                reason = f"exit_code:{exit_code}"
            elif manifest.runtime == "container":
                reason = f"container_aborted:{rstate or 'unknown'}"
            else:
                reason = "missing_exit_sentinel"
            with self._op_lock:
                cur = self.db.get_job(jid)
                if cur and cur["state"] == "collecting":
                    self.db.update_job_state(jid, "failed", exit_code=exit_code, reason=reason)
                    self.db.cascade_fail_dependents(jid)
        finally:
            with self._op_lock:
                self._inflight_collect.discard(jid)
            self.wake()

    def _do_stage_and_launch(
        self,
        host: HostConfig,
        jid: str,
        manifest: JobManifest,
        *,
        image_sha: str | None,
        chain_shas: list[str],
        bundle_base_qcow2: Path | None,
        seed_iso_path: Path | None,
        inputs_iso_path: Path | None,
        image_kind: str,
        inputs_tar_path: Path | None,
        assigned_vcpus: int,
        temps: list[Path],
    ) -> None:
        """Runs outside self._op_lock so multi-GB rsync staging never stalls other workers or reaping."""
        launch_err: Exception | None = None
        try:
            self.transport.stage_and_launch(
                host,
                jid,
                manifest,
                image_sha=image_sha,
                chain_shas=chain_shas,
                bundle_base_qcow2=bundle_base_qcow2,
                seed_iso_path=seed_iso_path,
                inputs_iso_path=inputs_iso_path,
                image_kind=image_kind,
                inputs_tar_path=inputs_tar_path,
                vcpus_override=assigned_vcpus,
            )
        except Exception as e:
            launch_err = e
        finally:
            for tp in temps:
                tp.unlink(missing_ok=True)

        need_abort_remote = False
        need_cleanup = False
        with self._op_lock:
            self._inflight_stage.discard(jid)
            cur = self.db.get_job(jid)
            if cur is None or cur["state"] != "staging":
                # Canceled or hard-paused while staging was in flight
                if launch_err is None:
                    need_abort_remote = True
                need_cleanup = True
            elif launch_err is not None:
                need_cleanup = True
                self._cooldown_until[host.name] = time.monotonic() + 30.0
                handle_preemption(self.db, jid, manifest, f"preempted:launch_error:{launch_err}")
            else:
                self._launched_at[jid] = time.monotonic()
                self.db.update_job_state(jid, "running", host=host.name, image_sha256=image_sha)

        if need_abort_remote:
            try:
                self.transport.cancel_unit(host, jid)
            except Exception:
                pass
        if need_cleanup:
            self._safe_cleanup(host, jid)
        self.wake()

    def _publish_job_overlay(self, job: dict[str, Any], manifest: JobManifest, host: HostConfig) -> None:
        assert manifest.cache_publish is not None
        jid = job["id"]
        self.paths.staging.mkdir(parents=True, exist_ok=True)
        if manifest.runtime == "container":
            tmp_oci = self.paths.staging / f"overlay-{jid}.oci.tar"
            try:
                self.transport.pull_overlay(host, jid, tmp_oci, filename="overlay.oci.tar")
                publish_oci_archive(
                    self.paths,
                    self.db,
                    archive_path=tmp_oci,
                    publish_name=manifest.cache_publish,
                )
            finally:
                tmp_oci.unlink(missing_ok=True)
            return
        tmp_overlay = self.paths.staging / f"overlay-{jid}.qcow2"
        try:
            self.transport.pull_overlay(host, jid, tmp_overlay)
            bundle_base: Path | None = None
            if not manifest.image_from.startswith("cache:"):
                blobs = job.get("blobs") or {}
                bsha = blobs.get(manifest.image_from)
                if bsha:
                    bundle_base = self.paths.blob_path(bsha)
            publish_overlay(
                self.paths,
                self.db,
                overlay_path=tmp_overlay,
                base_sha256=job.get("image_sha256"),
                publish_name=manifest.cache_publish,
                keep_layers=manifest.keep_layers,
                bundle_base_path=bundle_base,
            )
        finally:
            tmp_overlay.unlink(missing_ok=True)

    def _safe_cleanup(self, host: HostConfig, job_id: str) -> None:
        try:
            self.transport.cleanup_run(host, job_id)
        except Exception:
            pass

    def _resolve_job_artifacts(
        self,
        job: dict[str, Any],
        manifest: JobManifest,
    ) -> tuple[str | None, str, list[str], Path | None, Path | None, Path | None, Path | None, list[Path]]:
        """Resolve base image, seed.iso, inputs.iso / inputs.tar; return artifacts + temp files."""
        jid = job["id"]
        blobs = job.get("blobs") or {}
        temps: list[Path] = []
        image_sha: str | None = None
        image_kind = "oci" if manifest.runtime == "container" else "qcow2"
        chain: list[str] = []
        bundle_base: Path | None = None

        if manifest.image_from.startswith("cache:"):
            image_sha, image_kind = resolve_cache_ref(self.db, manifest.image_from)
            assert image_sha is not None
            chain = layer_chain(self.db, image_sha)
            for sha in chain:
                touch_layer(self.db, sha)
        elif manifest.image_from.startswith("oci:"):
            image_kind = "oci"
        elif manifest.image_from.startswith("blob:"):
            bundle_base = self.paths.blob_path(manifest.image_from[5:])
        else:
            bsha = blobs.get(manifest.image_from)
            if not bsha:
                raise FileNotFoundError(f"missing bundle image blob {manifest.image_from!r}")
            bundle_base = self.paths.blob_path(bsha)

        seed_iso: Path | None = None
        inputs_iso: Path | None = None
        inputs_tar: Path | None = None

        if manifest.runtime == "container":
            base_tar = self.paths.blob_path(blobs[manifest.inputs_tar]) if manifest.inputs_tar else None
            if manifest.needs_outputs:
                parent_dirs = {pid: self.paths.job_outputs(pid) for pid in manifest.needs_outputs}
                inputs_tar = self.paths.staging / f"inputs-{jid}.tar"
                build_inputs_tar_with_outputs(base_tar, parent_dirs, inputs_tar)
                temps.append(inputs_tar)
            else:
                inputs_tar = base_tar
        else:
            if manifest.seed_iso:
                seed_iso = self.paths.blob_path(blobs[manifest.seed_iso])
            elif manifest.user_data:
                ud_path = self.paths.blob_path(blobs[manifest.user_data])
                seed_iso = self.paths.staging / f"seed-{jid}.iso"
                build_cidata_iso(ud_path, jid, seed_iso)
                temps.append(seed_iso)

            base_inputs = self.paths.blob_path(blobs[manifest.inputs_iso]) if manifest.inputs_iso else None
            if manifest.needs_outputs:
                parent_dirs = {pid: self.paths.job_outputs(pid) for pid in manifest.needs_outputs}
                inputs_iso = self.paths.staging / f"inputs-{jid}.iso"
                build_inputs_iso_with_outputs(base_inputs, parent_dirs, inputs_iso)
                temps.append(inputs_iso)
            else:
                inputs_iso = base_inputs

        return image_sha, image_kind, chain, bundle_base, seed_iso, inputs_iso, inputs_tar, temps

    def _sync_running_logs(self, jobs: list[dict[str, Any]], probes: dict[str, dict[str, Any]]) -> None:
        """Incrementally sync logs for actively running jobs outside self._op_lock."""
        pairs: list[tuple[HostConfig, str]] = []
        with self._op_lock:
            inflight = self._inflight_stage | self._inflight_collect
        for job in jobs:
            jid = job["id"]
            if jid in inflight:
                continue
            hname = job.get("host")
            host = self.host_by_name.get(hname) if hname else None
            probe = probes.get(hname) if hname else None
            if not host or not probe or not probe.get("reachable"):
                continue
            uinfo = (probe.get("units") or {}).get(f"cells-job-{jid}.service")
            if (uinfo or {}).get("active_state") in ("active", "activating", "reloading"):
                pairs.append((host, jid))

        def _sync_one(pair: tuple[HostConfig, str]) -> None:
            try:
                self.transport.sync_logs(pair[0], pair[1])
            except Exception:
                pass

        if len(pairs) > 1 and self.async_ops:
            futs = [self._pool.submit(_sync_one, p) for p in pairs]
            for f in futs:
                f.result()
        else:
            for p in pairs:
                _sync_one(p)

    def tick(self) -> None:
        """One non-blocking scheduling + supervision cycle. Probing occurs ONLY when active or runnable jobs exist."""
        with self._op_lock:
            active = self.db.active_jobs()
            skip_supervise = set(self._inflight_stage) | set(self._inflight_collect)
            queued = self.db.queued_jobs()
            runnable = [j for j in queued if self.db.predecessors_satisfied(j["id"])]
            if not active and not runnable:
                return
            if runnable:
                target_hosts = [h.name for h in self.hosts]
            else:
                target_hosts = sorted({j["host"] for j in active if j.get("host")})

        # Probe due hosts outside _op_lock (in parallel). Record probe_started_at BEFORE
        # probing so any job whose background launch finishes mid-probe is never judged
        # against a stale probe snapshot.
        probe_started_at = time.monotonic()
        probes = self._probe_hosts(target_hosts)

        # Sync logs for still-running units outside _op_lock (in parallel)
        self._sync_running_logs(active, probes)

        # 1. Supervise active jobs under _op_lock (finalization runs asynchronously in _pool)
        need_full_probe = False
        with self._op_lock:
            for job in active:
                if job["id"] in skip_supervise:
                    continue
                self._supervise_one(job, probes, probe_started_at=probe_started_at)
            runnable = [j for j in self.db.queued_jobs() if self.db.predecessors_satisfied(j["id"])]
            if runnable and len(probes) < len(self.hosts):
                need_full_probe = True

        if need_full_probe:
            probes = self._probe_hosts([h.name for h in self.hosts])

        # 2. Schedule runnable queued jobs under _op_lock (staging/launch runs asynchronously in _pool)
        with self._op_lock:
            runnable = [j for j in self.db.queued_jobs() if self.db.predecessors_satisfied(j["id"])]
            active_by_host = self._active_by_host(probes)
            for job in runnable:
                jid = job["id"]
                manifest = JobManifest.from_dict(job["manifest"])
                try:
                    image_sha, image_kind, chain, bundle_base, seed_iso, inputs_iso, inputs_tar, temps = self._resolve_job_artifacts(
                        job, manifest
                    )
                except FileNotFoundError as e:
                    self.db.update_job_state(jid, "failed", reason=f"artifact_error:{e}")
                    self.db.cascade_fail_dependents(jid)
                    continue

                choice = pick_host_with_vcpus(
                    self.hosts,
                    self.db,
                    probes,
                    manifest,
                    active_by_host,
                    image_sha=image_sha,
                    cooldown_until=self._cooldown_until,
                )
                if not choice:
                    for tp in temps:
                        tp.unlink(missing_ok=True)
                    continue
                host, assigned_vcpus = choice
                self.db.update_job_state(jid, "staging", host=host.name, image_sha256=image_sha)
                self._assigned_vcpus[jid] = assigned_vcpus
                self._inflight_stage.add(jid)
                active_by_host.setdefault(host.name, []).append(
                    ActiveJob(jid, assigned_vcpus, manifest.memory_mb, 0.0)
                )
                self._submit_bg(
                    self._do_stage_and_launch,
                    host,
                    jid,
                    manifest,
                    image_sha=image_sha,
                    chain_shas=chain,
                    bundle_base_qcow2=bundle_base,
                    seed_iso_path=seed_iso,
                    inputs_iso_path=inputs_iso,
                    image_kind=image_kind,
                    inputs_tar_path=inputs_tar,
                    assigned_vcpus=assigned_vcpus,
                    temps=temps,
                )

    def start_servers(self) -> None:
        self._http = serve_unix(self.sock, self.api, read_only=False)
        threading.Thread(target=self._http.serve_forever, daemon=True, name="cells-api").start()
        if self.web_sock is not None:
            from cells.web import serve_web_unix

            self._web_http = serve_web_unix(self.web_sock, self.api)
            threading.Thread(target=self._web_http.serve_forever, daemon=True, name="cells-web").start()

    def serve(self) -> None:
        self.reconcile()
        self.start_servers()
        try:
            while not self._stop.is_set():
                try:
                    self.tick()
                except Exception as e:
                    print(f"[cells] tick error: {e}", file=sys.stderr, flush=True)
                self._wake.wait(timeout=self.tick_interval)
                self._wake.clear()
        finally:
            if self._http:
                self._http.shutdown()
                self._http.server_close()
            if self._web_http:
                self._web_http.shutdown()
                self._web_http.server_close()
            self._pool.shutdown(wait=True, cancel_futures=False)

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()


def main(argv: list[str] | None = None) -> int:
    from cells import DEFAULT_HOSTS, DEFAULT_SOCKET, DEFAULT_STATE_ROOT, DEFAULT_WEB_SOCKET

    p = argparse.ArgumentParser(prog="cells-daemon")
    p.add_argument("--root", type=Path, default=Path(os.environ.get("CELLS_ROOT", str(DEFAULT_STATE_ROOT))))
    p.add_argument("--hosts", type=Path, default=Path(os.environ.get("CELLS_HOSTS", str(DEFAULT_HOSTS))))
    p.add_argument("--sock", type=Path, default=Path(os.environ.get("CELLS_SOCKET", str(DEFAULT_SOCKET))))
    p.add_argument("--web-sock", type=Path, default=Path(os.environ.get("CELLS_WEB_SOCKET", str(DEFAULT_WEB_SOCKET))))
    p.add_argument("--no-web", action="store_true")
    p.add_argument("--ssh-key", type=Path, default=None)
    args = p.parse_args(argv)

    ssh_key = args.ssh_key
    if ssh_key is None:
        default_key = Path.home() / ".ssh" / "id_ed25519"
        if default_key.is_file():
            ssh_key = default_key

    d = CellsDaemon(
        CellsPaths(args.root),
        args.hosts,
        sock=args.sock,
        web_sock=None if args.no_web else args.web_sock,
        ssh_key=ssh_key,
    )

    def _on_sig(_signum, _frame) -> None:
        d.stop()

    signal.signal(signal.SIGTERM, _on_sig)
    signal.signal(signal.SIGINT, _on_sig)

    d.serve()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
