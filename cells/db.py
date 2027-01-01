from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from typing import Any, Iterator

from cells.paths import CellsPaths
from cells.schema import JobManifest, ValidationError

TERMINAL = frozenset({"succeeded", "failed", "canceled", "timed_out"})
NON_TERMINAL = frozenset({"queued", "staging", "running", "collecting"})
_UNSET: Any = object()


def new_job_id() -> str:
    return f"c-{time.strftime('%Y%m%d')}-{uuid.uuid4().hex[:8]}"


SCHEMA_SQL = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS jobs (
  id TEXT PRIMARY KEY,
  project TEXT NOT NULL,
  priority INTEGER NOT NULL,
  state TEXT NOT NULL,
  host TEXT,
  manifest_json TEXT NOT NULL,
  preemptions INTEGER NOT NULL DEFAULT 0,
  exit_code INTEGER,
  reason TEXT,
  created_at REAL NOT NULL,
  updated_at REAL NOT NULL,
  started_at REAL,
  finished_at REAL,
  image_sha256 TEXT,
  publish_name TEXT
);

CREATE TABLE IF NOT EXISTS job_after (
  job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  after_id TEXT NOT NULL,
  PRIMARY KEY (job_id, after_id)
);

CREATE TABLE IF NOT EXISTS job_needs_outputs (
  job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  parent_id TEXT NOT NULL,
  PRIMARY KEY (job_id, parent_id)
);

CREATE TABLE IF NOT EXISTS blobs (
  sha256 TEXT PRIMARY KEY,
  size_bytes INTEGER NOT NULL,
  created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS job_blobs (
  job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  sha256 TEXT NOT NULL REFERENCES blobs(sha256),
  relpath TEXT NOT NULL,
  PRIMARY KEY (job_id, relpath)
);

CREATE TABLE IF NOT EXISTS worker_pause (
  host TEXT PRIMARY KEY,
  paused INTEGER NOT NULL DEFAULT 0,
  hard INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS image_refs (
  name TEXT PRIMARY KEY,
  sha256 TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS image_layers (
  sha256 TEXT PRIMARY KEY,
  parent_sha256 TEXT,
  size_bytes INTEGER NOT NULL,
  last_used_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS worker_samples (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts REAL NOT NULL,
  host TEXT NOT NULL,
  reachable INTEGER NOT NULL,
  mem_available_mb REAL,
  unfaulted_mb REAL,
  load1 REAL,
  spool_free_gb REAL,
  active_jobs INTEGER,
  on_battery INTEGER,
  network_ok INTEGER
);

CREATE INDEX IF NOT EXISTS idx_jobs_state ON jobs(state);
CREATE INDEX IF NOT EXISTS idx_job_after_after ON job_after(after_id);
CREATE INDEX IF NOT EXISTS idx_worker_samples_ts ON worker_samples(ts);
CREATE INDEX IF NOT EXISTS idx_worker_samples_host ON worker_samples(host, ts);
"""


class Database:
    def __init__(self, paths: CellsPaths):
        self.paths = paths
        paths.ensure_layout()
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(paths.db_path, check_same_thread=False, timeout=30.0)
        self.conn.row_factory = sqlite3.Row
        with self._lock:
            self.conn.executescript(SCHEMA_SQL)
            # Idempotent schema migrations for existing databases
            cols = {r[1] for r in self.conn.execute("PRAGMA table_info(image_layers)")}
            if "kind" not in cols:
                self.conn.execute("ALTER TABLE image_layers ADD COLUMN kind TEXT NOT NULL DEFAULT 'qcow2'")
            self.conn.commit()

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            try:
                yield self.conn
                self.conn.commit()
            except Exception:
                self.conn.rollback()
                raise

    def has_job(self, job_id: str) -> bool:
        with self._lock:
            row = self.conn.execute("SELECT 1 FROM jobs WHERE id=?", (job_id,)).fetchone()
            return row is not None

    def all_job_ids(self) -> set[str]:
        with self._lock:
            return {r[0] for r in self.conn.execute("SELECT id FROM jobs")}

    def _insert_job_locked(
        self,
        manifest: JobManifest,
        *,
        job_id: str,
        blob_map: dict[str, str] | None = None,
    ) -> None:
        now = time.time()
        manifest_obj = manifest.to_dict()
        manifest_obj["id"] = job_id
        manifest_json = json.dumps(manifest_obj, sort_keys=True)
        self.conn.execute(
            """INSERT INTO jobs(
               id, project, priority, state, manifest_json,
               created_at, updated_at, publish_name)
               VALUES(?,?,?,?,?,?,?,?)""",
            (
                job_id,
                manifest.project,
                manifest.priority,
                "queued",
                manifest_json,
                now,
                now,
                manifest.cache_publish,
            ),
        )
        for a in manifest.after:
            self.conn.execute(
                "INSERT INTO job_after(job_id, after_id) VALUES(?,?)", (job_id, a)
            )
        for p in manifest.needs_outputs:
            self.conn.execute(
                "INSERT INTO job_needs_outputs(job_id, parent_id) VALUES(?,?)",
                (job_id, p),
            )
        for rel, sha in (blob_map or {}).items():
            self.conn.execute(
                "INSERT OR IGNORE INTO job_blobs(job_id, sha256, relpath) VALUES(?,?,?)",
                (job_id, sha, rel),
            )

    def insert_job(
        self,
        manifest: JobManifest,
        *,
        job_id: str,
        manifest_json: str | None = None,
        blob_map: dict[str, str] | None = None,
    ) -> None:
        with self.transaction():
            self._insert_job_locked(manifest, job_id=job_id, blob_map=blob_map)

    def insert_batch(
        self,
        items: list[tuple[str, JobManifest, dict[str, str]]],
    ) -> list[str]:
        with self.transaction():
            existing = {r[0] for r in self.conn.execute("SELECT id FROM jobs")}
            batch_ids: set[str] = set()
            edges: list[tuple[str, str]] = []
            for jid, manifest, _blobs in items:
                if jid in existing or jid in batch_ids:
                    raise ValidationError(f"duplicate job.id {jid!r}")
                batch_ids.add(jid)
                for a in manifest.after:
                    edges.append((a, jid))
            validate_dag(batch_ids, edges, known=existing)
            out: list[str] = []
            for jid, manifest, blobs in items:
                self._insert_job_locked(manifest, job_id=jid, blob_map=blobs)
                out.append(jid)
            # If any existing parent is already in a failed/canceled/timed_out state, cascade immediately
            for jid, manifest, _blobs in items:
                for a in manifest.after:
                    if a in existing:
                        row = self.conn.execute("SELECT state FROM jobs WHERE id=?", (a,)).fetchone()
                        if row and row[0] in ("failed", "canceled", "timed_out"):
                            self._cascade_fail_locked(a)
                            break
            return out

    def register_blob(self, sha256: str, size_bytes: int) -> bool:
        with self.transaction():
            cur = self.conn.execute(
                "INSERT OR IGNORE INTO blobs(sha256, size_bytes, created_at) VALUES(?,?,?)",
                (sha256, size_bytes, time.time()),
            )
            return cur.rowcount > 0

    def link_job_blob(self, job_id: str, sha256: str, relpath: str) -> None:
        with self.transaction():
            self.conn.execute(
                "INSERT OR IGNORE INTO job_blobs(job_id, sha256, relpath) VALUES(?,?,?)",
                (job_id, sha256, relpath),
            )

    def blob_exists(self, sha256: str) -> bool:
        with self._lock:
            row = self.conn.execute("SELECT 1 FROM blobs WHERE sha256=?", (sha256,)).fetchone()
            return row is not None and self.paths.blob_path(sha256).is_file()

    def _hydrate_job_locked(self, row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        jid = d["id"]
        d["after"] = [
            r[0]
            for r in self.conn.execute(
                "SELECT after_id FROM job_after WHERE job_id=? ORDER BY after_id", (jid,)
            )
        ]
        d["needs_outputs"] = [
            r[0]
            for r in self.conn.execute(
                "SELECT parent_id FROM job_needs_outputs WHERE job_id=? ORDER BY parent_id",
                (jid,),
            )
        ]
        d["blobs"] = {
            r[0]: r[1]
            for r in self.conn.execute(
                "SELECT relpath, sha256 FROM job_blobs WHERE job_id=? ORDER BY relpath",
                (jid,),
            )
        }
        try:
            d["manifest"] = json.loads(d["manifest_json"])
        except json.JSONDecodeError:
            d["manifest"] = {}
        return d

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            if not row:
                return None
            return self._hydrate_job_locked(row)

    def list_jobs(self, *, state: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            if state:
                rows = self.conn.execute(
                    "SELECT * FROM jobs WHERE state=? ORDER BY updated_at DESC LIMIT ?",
                    (state, limit),
                ).fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT * FROM jobs ORDER BY updated_at DESC LIMIT ?", (limit,)
                ).fetchall()
            return [self._hydrate_job_locked(r) for r in rows]

    def queued_jobs(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM jobs WHERE state='queued' ORDER BY priority DESC, created_at ASC"
            ).fetchall()
            return [self._hydrate_job_locked(r) for r in rows]

    def active_jobs(self, host: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            if host is not None:
                rows = self.conn.execute(
                    "SELECT * FROM jobs WHERE host=? AND state IN ('staging','running','collecting') ORDER BY started_at ASC",
                    (host,),
                ).fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT * FROM jobs WHERE state IN ('staging','running','collecting') ORDER BY started_at ASC"
                ).fetchall()
            return [self._hydrate_job_locked(r) for r in rows]

    def dependents_of(self, job_id: str) -> list[str]:
        with self._lock:
            return [
                r[0]
                for r in self.conn.execute(
                    "SELECT job_id FROM job_after WHERE after_id=? ORDER BY job_id", (job_id,)
                )
            ]

    def update_job_state(
        self,
        job_id: str,
        state: str,
        *,
        host: str | None = _UNSET,
        reason: str | None = _UNSET,
        exit_code: int | None = _UNSET,
        image_sha256: str | None = _UNSET,
    ) -> None:
        now = time.time()
        fields = ["state=?", "updated_at=?"]
        vals: list[Any] = [state, now]
        if host is not _UNSET:
            fields.append("host=?")
            vals.append(host)
        if reason is not _UNSET:
            fields.append("reason=?")
            vals.append(reason)
        if exit_code is not _UNSET:
            fields.append("exit_code=?")
            vals.append(exit_code)
        if image_sha256 is not _UNSET:
            fields.append("image_sha256=?")
            vals.append(image_sha256)
        if state in TERMINAL:
            fields.append("finished_at=?")
            vals.append(now)
        elif state == "queued":
            fields.append("started_at=NULL")
            fields.append("finished_at=NULL")
        if state == "running":
            fields.append("started_at=COALESCE(started_at, ?)")
            vals.append(now)
        vals.append(job_id)
        with self.transaction():
            self.conn.execute(f"UPDATE jobs SET {', '.join(fields)} WHERE id=?", vals)
        self.write_status_json(job_id)

    def increment_preemptions(self, job_id: str) -> int:
        with self.transaction():
            self.conn.execute(
                "UPDATE jobs SET preemptions=preemptions+1, updated_at=? WHERE id=?",
                (time.time(), job_id),
            )
            row = self.conn.execute(
                "SELECT preemptions FROM jobs WHERE id=?", (job_id,)
            ).fetchone()
            return int(row[0])

    def cascade_fail_dependents(self, parent_id: str) -> list[str]:
        with self.transaction():
            failed = self._cascade_fail_locked(parent_id)
        for jid in failed:
            self.write_status_json(jid)
        return failed

    def _cascade_fail_locked(self, parent_id: str) -> list[str]:
        reason = f"dependency_failed:{parent_id}"
        out: list[str] = []
        now = time.time()
        rows = self.conn.execute(
            """SELECT j.id FROM jobs j
               JOIN job_after a ON a.job_id=j.id
               WHERE a.after_id=? AND j.state='queued'""",
            (parent_id,),
        ).fetchall()
        for (jid,) in rows:
            self.conn.execute(
                "UPDATE jobs SET state='failed', reason=?, updated_at=?, finished_at=? WHERE id=?",
                (reason, now, now, jid),
            )
            out.append(jid)
            out.extend(self._cascade_fail_locked(jid))
        return out

    def predecessors_satisfied(self, job_id: str) -> bool:
        with self._lock:
            rows = self.conn.execute(
                "SELECT after_id FROM job_after WHERE job_id=?", (job_id,)
            ).fetchall()
            for (aid,) in rows:
                row = self.conn.execute("SELECT state FROM jobs WHERE id=?", (aid,)).fetchone()
                if not row or row[0] != "succeeded":
                    return False
            return True

    def set_worker_pause(self, host: str, paused: bool, *, hard: bool = False) -> None:
        with self.transaction():
            self.conn.execute(
                """INSERT INTO worker_pause(host, paused, hard) VALUES(?,?,?)
                   ON CONFLICT(host) DO UPDATE SET paused=excluded.paused, hard=excluded.hard""",
                (host, int(paused), int(hard)),
            )

    def worker_paused(self, host: str) -> tuple[bool, bool]:
        with self._lock:
            row = self.conn.execute(
                "SELECT paused, hard FROM worker_pause WHERE host=?", (host,)
            ).fetchone()
            if not row:
                return False, False
            return bool(row[0]), bool(row[1])

    def record_worker_sample(self, sample: dict[str, Any]) -> None:
        now = float(sample.get("ts", time.time()))
        with self.transaction():
            self.conn.execute(
                """INSERT INTO worker_samples(
                   ts, host, reachable, mem_available_mb, unfaulted_mb, load1,
                   spool_free_gb, active_jobs, on_battery, network_ok)
                   VALUES(?,?,?,?,?,?,?,?,?,?)""",
                (
                    now,
                    sample["host"],
                    int(bool(sample.get("reachable", True))),
                    sample.get("mem_available_mb"),
                    sample.get("unfaulted_mb"),
                    sample.get("load1"),
                    sample.get("spool_free_gb"),
                    sample.get("active_jobs"),
                    None if sample.get("on_battery") is None else int(bool(sample["on_battery"])),
                    None if sample.get("network_ok") is None else int(bool(sample["network_ok"])),
                ),
            )
            cutoff = now - 86400
            self.conn.execute("DELETE FROM worker_samples WHERE ts<?", (cutoff,))

    def latest_worker_sample(self, host: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM worker_samples WHERE host=? ORDER BY ts DESC LIMIT 1",
                (host,),
            ).fetchone()
            return dict(row) if row else None

    def worker_samples(self, host: str, *, limit: int = 300) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM worker_samples WHERE host=? ORDER BY ts DESC LIMIT ?",
                (host, limit),
            ).fetchall()
            return [dict(r) for r in reversed(rows)]

    def job_counts(self) -> dict[str, int]:
        with self._lock:
            return {
                state: cnt
                for state, cnt in self.conn.execute("SELECT state, COUNT(*) FROM jobs GROUP BY state")
            }

    def write_status_json(self, job_id: str) -> None:
        job = self.get_job(job_id)
        if not job:
            return
        store = self.paths.job_store(job_id)
        store.mkdir(parents=True, exist_ok=True)
        tmp = store / ".status.json.tmp"
        tmp.write_text(json.dumps(job, indent=2), encoding="utf-8")
        tmp.replace(store / "status.json")


def validate_dag(
    job_ids: set[str],
    edges: list[tuple[str, str]],
    *,
    known: set[str] | None = None,
) -> None:
    known = known or set()
    graph: dict[str, list[str]] = {j: [] for j in job_ids}
    for after_id, job_id in edges:
        if after_id not in job_ids and after_id not in known:
            raise ValidationError(f"after references unknown job {after_id!r}")
        if job_id not in job_ids:
            raise ValidationError(f"job {job_id!r} missing from batch")
        if after_id == job_id:
            raise ValidationError(f"job {job_id!r} cannot depend on itself")
        if after_id in job_ids:
            graph.setdefault(after_id, []).append(job_id)

    visiting: set[str] = set()
    visited: set[str] = set()

    def dfs(n: str) -> None:
        if n in visiting:
            raise ValidationError("cyclic after graph")
        if n in visited:
            return
        visiting.add(n)
        for m in graph.get(n, []):
            if m in job_ids:
                dfs(m)
        visiting.remove(n)
        visited.add(n)

    for jid in sorted(job_ids):
        dfs(jid)
