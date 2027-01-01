from __future__ import annotations

import io
import json
import os
import socket
import tarfile
import time
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from socketserver import ThreadingMixIn, UnixStreamServer
from typing import Any, Callable
from urllib.parse import parse_qs, unquote, urlparse

from cells.blobs import hash_bundle_files, ingest_blob_bytes, ingest_blob_file, ingest_blob_stream
from cells.cache import delete_image_ref, gc_blobs, gc_paths, import_image
from cells.db import Database, new_job_id
from cells.paths import CellsPaths
from cells.schema import HostConfig, JobManifest, SHA256_RE, ValidationError, parse_job_toml, validate_job_id
from cells.scheduler import ActiveJob, unfaulted_mem_mb


class DuplicateJobError(ValidationError):
    pass


class CellsAPI:
    def __init__(
        self,
        paths: CellsPaths,
        db: Database,
        *,
        hosts: list[HostConfig] | None = None,
        probes_provider: Callable[[], dict[str, dict[str, Any]]] | None = None,
        on_change: Callable[[], None] | None = None,
        on_cancel: Callable[[str], None] | None = None,
        on_hard_pause: Callable[[str], None] | None = None,
    ):
        self.paths = paths
        self.db = db
        self.hosts: list[HostConfig] = hosts or []
        self.probes_provider = probes_provider or (lambda: {})
        self.on_change = on_change or (lambda: None)
        self.on_cancel = on_cancel
        self.on_hard_pause = on_hard_pause

    def _host_views(self, *, sample_limit: int = 240) -> list[dict[str, Any]]:
        live_probes = self.probes_provider()
        known_names = [h.name for h in self.hosts]
        host_by_name = {h.name: h for h in self.hosts}
        # Include any host present in worker_pause even if hosts list is empty (e.g. unit tests)
        with self.db._lock:
            for (hname,) in self.db.conn.execute("SELECT host FROM worker_pause"):
                if hname not in host_by_name:
                    known_names.append(hname)

        out: list[dict[str, Any]] = []
        for name in known_names:
            cfg = host_by_name.get(name)
            paused, hard = self.db.worker_paused(name)
            active_rows = self.db.active_jobs(host=name)
            probe = live_probes.get(name)
            latest = self.db.latest_worker_sample(name)
            samples = self.db.worker_samples(name, limit=sample_limit)
            units = (probe or {}).get("units") or {}

            active_objs: list[ActiveJob] = []
            active_summaries: list[dict[str, Any]] = []
            for r in active_rows:
                m = r.get("manifest") or {}
                unit_name = f"cells-job-{r['id']}.service"
                uinfo = units.get(unit_name) or {}
                cur_mb = float(uinfo.get("memory_current_mb", 0.0))
                active_objs.append(
                    ActiveJob(
                        job_id=r["id"],
                        vcpus=int(m.get("vcpus", 1)),
                        memory_mb=int(m.get("memory_mb", 0)),
                        current_mem_mb=cur_mb,
                    )
                )
                active_summaries.append(
                    {
                        "id": r["id"],
                        "project": r["project"],
                        "state": r["state"],
                        "runtime": m.get("runtime", "vm"),
                        "vcpus": int(m.get("vcpus", 1)),
                        "memory_mb": int(m.get("memory_mb", 0)),
                        "disk_gb": int(m.get("disk_gb", 0)),
                        "network": m.get("network", "none"),
                        "current_mem_mb": round(cur_mb, 1),
                        "started_at": r.get("started_at"),
                    }
                )

            unfaulted = round(unfaulted_mem_mb(active_objs), 1)
            out.append(
                {
                    "host": name,
                    "config": cfg.to_public_dict() if cfg else None,
                    "paused": paused,
                    "hard_pause": hard,
                    "reachable": bool(probe.get("reachable", False))
                    if probe is not None
                    else (bool(latest["reachable"]) if latest else None),
                    "probe": probe,
                    "latest_sample": latest,
                    "samples": samples,
                    "active_jobs": active_summaries,
                    "unfaulted_mb": unfaulted,
                }
            )
        return out

    def cache_info(self) -> dict[str, Any]:
        with self.db._lock:
            refs = [
                dict(r)
                for r in self.db.conn.execute("SELECT name, sha256 FROM image_refs ORDER BY name")
            ]
            layers = [
                dict(r)
                for r in self.db.conn.execute(
                    "SELECT sha256, parent_sha256, size_bytes, last_used_at FROM image_layers ORDER BY last_used_at DESC"
                )
            ]
        total_bytes = sum(
            p.stat().st_size
            for p in (list(self.paths.cache_images.glob("*.qcow2")) + list(self.paths.cache_images.glob("*.oci.tar")))
            if p.is_file()
        )
        return {
            "refs": refs,
            "layers": layers,
            "total_bytes": total_bytes,
            "ref_count": len(refs),
            "layer_count": len(layers),
        }

    def overview(self) -> dict[str, Any]:
        counts = self.db.job_counts()
        cache = self.cache_info()
        workers = self._host_views(sample_limit=120)
        recent = self.db.list_jobs(limit=30)
        return {
            "ts": time.time(),
            "hub_host": socket.gethostname(),
            "job_counts": counts,
            "workers": workers,
            "active_jobs": self.db.active_jobs(),
            "recent_jobs": recent,
            "cache_bytes": cache["total_bytes"],
            "cache": {
                "total_bytes": cache["total_bytes"],
                "ref_count": cache["ref_count"],
                "layer_count": cache["layer_count"],
            },
        }

    def job_detail(self, job_id: str) -> dict[str, Any] | None:
        job = self.db.get_job(job_id)
        if not job:
            return None
        job["dependents"] = self.db.dependents_of(job_id)
        out_dir = self.paths.job_outputs(job_id)
        outputs: list[dict[str, Any]] = []
        if out_dir.is_dir():
            for p in sorted(out_dir.rglob("*")):
                if p.is_file():
                    outputs.append(
                        {
                            "path": str(p.relative_to(out_dir)).replace("\\", "/"),
                            "size_bytes": p.stat().st_size,
                        }
                    )
        job["outputs"] = outputs
        return job

    def has_blobs(self, hashes: list[str]) -> dict[str, bool]:
        return {h: self.db.blob_exists(h) for h in hashes if SHA256_RE.match(h)}

    def _validate_manifest_blobs(self, manifest: JobManifest, blobs: dict[str, str]) -> dict[str, str]:
        clean: dict[str, str] = {}
        for rel, sha in blobs.items():
            if not SHA256_RE.match(sha):
                raise ValidationError(f"invalid blob sha256 for {rel!r}: {sha!r}")
            if not self.db.blob_exists(sha):
                raise ValidationError(f"missing blob {sha} for {rel!r}")
            clean[rel] = sha
        for req_rel in manifest.referenced_files():
            if req_rel not in clean:
                raise ValidationError(f"referenced bundle file {req_rel!r} missing from uploaded blobs")
        return clean

    def submit_manifest(
        self,
        job_toml: str,
        blobs: dict[str, str],
        *,
        job_id: str | None = None,
    ) -> str:
        manifest = parse_job_toml(job_toml)
        jid = validate_job_id(job_id) if job_id is not None else (manifest.id or new_job_id())
        if self.db.has_job(jid):
            raise DuplicateJobError(f"duplicate job.id {jid!r}")
        clean_blobs = self._validate_manifest_blobs(manifest, blobs)
        self.db.insert_batch([(jid, manifest, clean_blobs)])
        store = self.paths.job_store(jid)
        store.mkdir(parents=True, exist_ok=True)
        (store / "job.toml").write_text(job_toml, encoding="utf-8")
        self.db.write_status_json(jid)
        self.on_change()
        return jid

    def submit_batch_manifests(self, jobs: list[dict[str, Any]]) -> list[str]:
        if not jobs:
            raise ValidationError("empty batch")
        prepared: list[tuple[str, JobManifest, dict[str, str], str]] = []
        for entry in jobs:
            toml_text = entry.get("job_toml")
            if not isinstance(toml_text, str):
                raise ValidationError("each batch entry requires job_toml")
            manifest = parse_job_toml(toml_text)
            raw_id = entry.get("job_id")
            jid = validate_job_id(raw_id) if raw_id is not None else (manifest.id or new_job_id())
            if self.db.has_job(jid):
                raise DuplicateJobError(f"duplicate job.id {jid!r}")
            clean_blobs = self._validate_manifest_blobs(manifest, entry.get("blobs") or {})
            prepared.append((jid, manifest, clean_blobs, toml_text))
        ids = self.db.insert_batch([(jid, m, b) for jid, m, b, _ in prepared])
        for jid, _m, _b, toml_text in prepared:
            store = self.paths.job_store(jid)
            store.mkdir(parents=True, exist_ok=True)
            (store / "job.toml").write_text(toml_text, encoding="utf-8")
            self.db.write_status_json(jid)
        self.on_change()
        return ids

    def submit_bundle(self, bundle_dir: Path, *, job_id: str | None = None) -> str:
        """Local-filesystem convenience wrapper used by tests and local scripts."""
        manifest_path = bundle_dir / "job.toml"
        if not manifest_path.is_file():
            raise ValidationError("missing job.toml")
        toml_text = manifest_path.read_text(encoding="utf-8")
        manifest = parse_job_toml(toml_text, bundle_dir=bundle_dir)
        jid = validate_job_id(job_id) if job_id is not None else (manifest.id or new_job_id())
        if self.db.has_job(jid):
            raise DuplicateJobError(f"duplicate job.id {jid!r}")
        hashes = hash_bundle_files(bundle_dir, skip=frozenset({"job.toml"}))
        blobs: dict[str, str] = {}
        for rel, sha in hashes.items():
            ingest_blob_file(self.paths, self.db, bundle_dir / rel)
            blobs[rel] = sha
        return self.submit_manifest(toml_text, blobs, job_id=jid)

    def submit_batch(self, bundles: list[Path]) -> list[str]:
        """Local-filesystem batch wrapper used by tests."""
        entries: list[dict[str, Any]] = []
        # Validate all bundles before ingesting any blobs
        parsed_bundles: list[tuple[Path, str, JobManifest]] = []
        for b in bundles:
            mp = b / "job.toml"
            if not mp.is_file():
                raise ValidationError(f"missing job.toml in {b}")
            txt = mp.read_text(encoding="utf-8")
            m = parse_job_toml(txt, bundle_dir=b)
            parsed_bundles.append((b, txt, m))
        for b, txt, m in parsed_bundles:
            hashes = hash_bundle_files(b, skip=frozenset({"job.toml"}))
            blobs: dict[str, str] = {}
            for rel, sha in hashes.items():
                ingest_blob_file(self.paths, self.db, b / rel)
                blobs[rel] = sha
            entries.append({"job_toml": txt, "blobs": blobs, "job_id": m.id})
        return self.submit_batch_manifests(entries)

    def cancel_job(self, job_id: str) -> None:
        job = self.db.get_job(job_id)
        if not job:
            raise KeyError(job_id)
        if job["state"] == "queued":
            self.db.update_job_state(job_id, "canceled", reason="user_cancel")
            self.db.cascade_fail_dependents(job_id)
            self.on_change()
            return
        if job["state"] in ("staging", "running", "collecting"):
            if self.on_cancel:
                self.on_cancel(job_id)
            else:
                self.db.update_job_state(job_id, "canceled", reason="user_cancel")
                self.db.cascade_fail_dependents(job_id)
            self.on_change()

    def pause_worker(self, host: str, *, hard: bool = False) -> None:
        self.db.set_worker_pause(host, True, hard=hard)
        if hard and self.on_hard_pause:
            self.on_hard_pause(host)
        self.on_change()

    def resume_worker(self, host: str) -> None:
        self.db.set_worker_pause(host, False, hard=False)
        self.on_change()


def make_handler(api: CellsAPI, *, read_only: bool = False):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.0"

        def log_message(self, *_a) -> None:
            return

        def _json(self, code: int, obj: object) -> None:
            body = json.dumps(obj).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_json(self) -> dict[str, Any]:
            n = int(self.headers.get("Content-Length", "0"))
            if n <= 0:
                return {}
            return json.loads(self.rfile.read(n).decode("utf-8"))

        def do_GET(self) -> None:  # noqa: N802
            try:
                self._handle_get()
            except ValidationError as e:
                self._json(400, {"error": str(e)})
            except KeyError as e:
                self._json(404, {"error": f"not found: {e}"})
            except Exception as e:
                self._json(500, {"error": str(e)})

        def _handle_get(self) -> None:
            parsed = urlparse(self.path)
            qs = parse_qs(parsed.query)
            p = parsed.path

            if p == "/v1/overview":
                return self._json(200, api.overview())
            if p == "/v1/jobs":
                state = qs.get("state", [None])[0]
                limit = max(1, min(1000, int(qs.get("limit", ["100"])[0])))
                return self._json(200, api.db.list_jobs(state=state, limit=limit))
            if p == "/v1/workers":
                limit = max(1, min(1000, int(qs.get("samples", ["240"])[0])))
                return self._json(200, api._host_views(sample_limit=limit))
            if p == "/v1/cache":
                return self._json(200, api.cache_info())

            parts = [unquote(x) for x in p.strip("/").split("/") if x]
            if len(parts) == 4 and parts[0] == "v1" and parts[1] == "jobs" and parts[3] == "logs":
                job_id = parts[2]
                job = api.db.get_job(job_id)
                if not job:
                    return self._json(404, {"error": "not found"})
                stream = qs.get("stream", ["job"])[0]
                offset = max(0, int(qs.get("offset", ["0"])[0]))
                fname = {
                    "job": "job.log",
                    "console": "console.log",
                    "stderr": "qemu.stderr",
                }.get(stream, "job.log")
                logp = api.paths.job_store(job_id) / fname
                data = logp.read_bytes() if logp.is_file() else b""
                chunk = data[offset:]
                return self._json(
                    200,
                    {
                        "job_id": job_id,
                        "stream": stream,
                        "state": job["state"],
                        "offset": offset,
                        "next_offset": offset + len(chunk),
                        "data": chunk.decode("utf-8", errors="replace"),
                    },
                )
            if len(parts) == 4 and parts[0] == "v1" and parts[1] == "jobs" and parts[3] == "outputs":
                if read_only:
                    return self._json(403, {"error": "forbidden on read-only socket"})
                job_id = parts[2]
                job = api.db.get_job(job_id)
                if not job:
                    return self._json(404, {"error": "not found"})
                out_dir = api.paths.job_outputs(job_id)
                buf = io.BytesIO()
                with tarfile.open(fileobj=buf, mode="w") as tf:
                    if out_dir.is_dir():
                        for fp in sorted(out_dir.rglob("*")):
                            if fp.is_file():
                                tf.add(fp, arcname=str(fp.relative_to(out_dir)).replace("\\", "/"))
                raw = buf.getvalue()
                self.send_response(200)
                self.send_header("Content-Type", "application/x-tar")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return
            if len(parts) == 3 and parts[0] == "v1" and parts[1] == "jobs":
                detail = api.job_detail(parts[2])
                if not detail:
                    return self._json(404, {"error": "not found"})
                return self._json(200, detail)
            self._json(404, {"error": "not found"})

        def do_PUT(self) -> None:  # noqa: N802
            if read_only:
                return self._json(405, {"error": "read-only socket"})
            try:
                parsed = urlparse(self.path)
                parts = [unquote(x) for x in parsed.path.strip("/").split("/") if x]
                if len(parts) == 3 and parts[0] == "v1" and parts[1] == "blobs":
                    sha = parts[2]
                    length = int(self.headers.get("Content-Length", "-1"))
                    ingest_blob_stream(api.paths, api.db, sha, self.rfile, length)
                    return self._json(201, {"ok": True, "sha256": sha})
                self._json(404, {"error": "not found"})
            except ValidationError as e:
                self._json(400, {"error": str(e)})
            except Exception as e:
                self._json(500, {"error": str(e)})

        def do_POST(self) -> None:  # noqa: N802
            if read_only:
                return self._json(405, {"error": "read-only socket"})
            try:
                self._handle_post()
            except DuplicateJobError as e:
                self._json(409, {"error": str(e)})
            except ValidationError as e:
                self._json(400, {"error": str(e)})
            except (KeyError, FileNotFoundError) as e:
                self._json(404, {"error": str(e)})
            except Exception as e:
                self._json(500, {"error": str(e)})

        def _handle_post(self) -> None:
            path = urlparse(self.path).path
            if path == "/v1/has-blobs":
                body = self._read_json()
                return self._json(200, api.has_blobs(body.get("sha256", [])))
            if path == "/v1/blobs":
                body = self._read_json()
                sha = body["sha256"]
                if api.db.blob_exists(sha):
                    return self._json(200, {"skipped": True, "sha256": sha})
                data = bytes.fromhex(body["data_hex"])
                ingest_blob_bytes(api.paths, api.db, sha, data)
                return self._json(201, {"ok": True, "sha256": sha})
            if path == "/v1/jobs/submit":
                body = self._read_json()
                if "job_toml" in body:
                    jid = api.submit_manifest(
                        body["job_toml"],
                        body.get("blobs") or {},
                        job_id=body.get("job_id"),
                    )
                elif "bundle_dir" in body:
                    jid = api.submit_bundle(Path(body["bundle_dir"]), job_id=body.get("job_id"))
                else:
                    raise ValidationError("expected job_toml + blobs")
                return self._json(201, {"job_id": jid})
            if path == "/v1/jobs/submit-batch":
                body = self._read_json()
                if "jobs" in body:
                    ids = api.submit_batch_manifests(body["jobs"])
                elif "bundle_dirs" in body:
                    ids = api.submit_batch([Path(p) for p in body["bundle_dirs"]])
                else:
                    raise ValidationError("expected jobs list")
                return self._json(201, {"job_ids": ids})
            parts = [unquote(x) for x in path.strip("/").split("/") if x]
            if len(parts) == 4 and parts[0] == "v1" and parts[1] == "jobs" and parts[3] == "cancel":
                api.cancel_job(parts[2])
                return self._json(200, {"ok": True})
            if path == "/v1/workers/pause":
                body = self._read_json()
                api.pause_worker(body["host"], hard=bool(body.get("hard")))
                return self._json(200, {"ok": True})
            if path == "/v1/workers/resume":
                body = self._read_json()
                api.resume_worker(body["host"])
                return self._json(200, {"ok": True})
            if path == "/v1/cache/import":
                body = self._read_json()
                name = body["name"]
                if "blob_sha256" in body:
                    src = api.paths.blob_path(body["blob_sha256"])
                elif "path" in body:
                    src = Path(body["path"])
                else:
                    raise ValidationError("expected blob_sha256 or path")
                sha = import_image(api.paths, api.db, name, src)
                return self._json(201, {"name": name, "sha256": sha})
            if path == "/v1/cache/gc":
                body = self._read_json()
                max_gb = body.get("max_gb")
                removed = gc_paths(
                    api.paths,
                    api.db,
                    max_gb=float(max_gb) if max_gb is not None else None,
                )
                removed_blobs = gc_blobs(api.paths, api.db)
                return self._json(200, {"removed": removed, "removed_blobs": removed_blobs})
            self._json(404, {"error": "not found"})

        def do_DELETE(self) -> None:  # noqa: N802
            if read_only:
                return self._json(405, {"error": "read-only socket"})
            try:
                parsed = urlparse(self.path)
                if parsed.path.startswith("/v1/cache/refs/"):
                    name = unquote(parsed.path[len("/v1/cache/refs/"):])
                    ok = delete_image_ref(api.db, name)
                    if not ok:
                        return self._json(404, {"error": "ref not found"})
                    return self._json(200, {"deleted": name})
                self._json(404, {"error": "not found"})
            except Exception as e:
                self._json(500, {"error": str(e)})

    return Handler


class UnixHTTPServer(ThreadingMixIn, UnixStreamServer):
    daemon_threads = True

    def __init__(self, sock_path: Path, handler, *, mode: int = 0o660):
        self.sock_path = sock_path
        sock_path.parent.mkdir(parents=True, exist_ok=True)
        if sock_path.exists():
            sock_path.unlink()
        old_umask = os.umask(0o007)
        try:
            super().__init__(str(sock_path), handler)
            os.chmod(sock_path, mode)
        finally:
            os.umask(old_umask)

    def server_close(self) -> None:
        super().server_close()
        try:
            self.sock_path.unlink(missing_ok=True)
        except OSError:
            pass


def serve_unix(sock_path: Path, api: CellsAPI, *, read_only: bool = False) -> UnixHTTPServer:
    handler = make_handler(api, read_only=read_only)
    return UnixHTTPServer(sock_path, handler)
