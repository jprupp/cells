from __future__ import annotations

import fcntl
import hashlib
import os
import shutil
import subprocess
import tarfile
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from cells.db import Database
from cells.paths import CellsPaths
from cells.schema import JobManifest, validate_cache_name


def sha256_qcow2(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def image_ext(kind: str) -> str:
    return ".oci.tar" if kind == "oci" else ".qcow2"


@contextmanager
def image_lock(cache_dir: Path, sha256: str) -> Iterator[None]:
    lock_path = cache_dir / f"{sha256}.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o640)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def image_path(cache_dir: Path, sha256: str, kind: str = "qcow2") -> Path:
    return cache_dir / f"{sha256}{image_ext(kind)}"


def find_image_file(cache_dir: Path, sha256: str, kind: str | None = None) -> Path:
    if kind is not None:
        return image_path(cache_dir, sha256, kind)
    for k in ("qcow2", "oci"):
        p = image_path(cache_dir, sha256, k)
        if p.exists():
            return p
    return image_path(cache_dir, sha256, "qcow2")


def layer_kind(db: Database, sha256: str) -> str:
    with db._lock:
        row = db.conn.execute("SELECT kind FROM image_layers WHERE sha256=?", (sha256,)).fetchone()
    return str(row[0]) if row and row[0] else "qcow2"


def qemu_backing_relative(path: Path) -> str | None:
    try:
        out = subprocess.run(
            ["qemu-img", "info", str(path)],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
    except (subprocess.CalledProcessError, FileNotFoundError):
        return None
    for line in out.splitlines():
        if line.startswith("backing file:"):
            val = line.split(":", 1)[1].strip()
            if " (actual path:" in val:
                val = val.split(" (actual path:", 1)[0].strip()
            return val
    return None


def resolve_cache_ref(db: Database, image_from: str) -> tuple[str | None, str]:
    """Return (sha256, kind) for cache:<name> or bundle/blob/oci ref."""
    if image_from.startswith("cache:"):
        name = image_from[6:]
        with db._lock:
            row = db.conn.execute("SELECT sha256 FROM image_refs WHERE name=?", (name,)).fetchone()
        if not row:
            raise FileNotFoundError(f"unknown cache ref {name!r}")
        sha = str(row[0])
        return sha, layer_kind(db, sha)
    return None, image_from


def register_layer(db: Database, sha256: str, parent: str | None, size_bytes: int, *, kind: str = "qcow2") -> None:
    now = time.time()
    with db.transaction():
        db.conn.execute(
            """INSERT INTO image_layers(sha256, parent_sha256, size_bytes, last_used_at, kind)
               VALUES(?,?,?,?,?)
               ON CONFLICT(sha256) DO UPDATE SET
                 parent_sha256=COALESCE(image_layers.parent_sha256, excluded.parent_sha256),
                 size_bytes=excluded.size_bytes,
                 last_used_at=excluded.last_used_at,
                 kind=excluded.kind""",
            (sha256, parent, size_bytes, now, kind),
        )


def touch_layer(db: Database, sha256: str) -> None:
    with db.transaction():
        db.conn.execute(
            "UPDATE image_layers SET last_used_at=? WHERE sha256=?",
            (time.time(), sha256),
        )


def set_image_ref(db: Database, name: str, sha256: str) -> None:
    validate_cache_name(name, "cache ref")
    with db.transaction():
        db.conn.execute(
            """INSERT INTO image_refs(name, sha256) VALUES(?,?)
               ON CONFLICT(name) DO UPDATE SET sha256=excluded.sha256""",
            (name, sha256),
        )


def delete_image_ref(db: Database, name: str) -> bool:
    with db.transaction():
        cur = db.conn.execute("DELETE FROM image_refs WHERE name=?", (name,))
        return cur.rowcount > 0


def layer_chain(db: Database, sha256: str) -> list[str]:
    """Return [base, ..., sha256] in ancestor-first order."""
    chain: list[str] = []
    seen: set[str] = set()
    cur: str | None = sha256
    with db._lock:
        while cur and cur not in seen:
            seen.add(cur)
            chain.append(cur)
            row = db.conn.execute(
                "SELECT parent_sha256 FROM image_layers WHERE sha256=?", (cur,)
            ).fetchone()
            cur = str(row[0]) if row and row[0] else None
    return list(reversed(chain))


def _detect_image_kind(src_path: Path, explicit_kind: str | None = None) -> str:
    if explicit_kind in ("qcow2", "oci"):
        return explicit_kind
    if src_path.name.endswith(".tar") or src_path.name.endswith(".oci"):
        return "oci"
    try:
        if tarfile.is_tarfile(src_path):
            return "oci"
    except OSError:
        pass
    return "qcow2"


def import_image(paths: CellsPaths, db: Database, name: str, src_path: Path, *, kind: str | None = None) -> str:
    """Import an external qcow2 or OCI archive into the content-addressed cache under `name`."""
    validate_cache_name(name, "cache name")
    if not src_path.is_file():
        raise FileNotFoundError(f"image not found: {src_path}")
    paths.cache_images.mkdir(parents=True, exist_ok=True)
    img_kind = _detect_image_kind(src_path, kind)
    tmp_flat: Path | None = None
    actual_src = src_path
    try:
        if img_kind == "qcow2":
            backing = qemu_backing_relative(src_path)
            if backing:
                fd, tmp_name = tempfile.mkstemp(prefix=".import-flat-", suffix=".qcow2", dir=paths.staging)
                os.close(fd)
                tmp_flat = Path(tmp_name)
                subprocess.run(
                    ["qemu-img", "convert", "-O", "qcow2", str(src_path), str(tmp_flat)],
                    check=True,
                    capture_output=True,
                )
                actual_src = tmp_flat
        sha = sha256_qcow2(actual_src)
        dest = image_path(paths.cache_images, sha, img_kind)
        with image_lock(paths.cache_images, sha):
            if not dest.exists():
                part = paths.cache_images / f".{sha}{image_ext(img_kind)}.part"
                try:
                    # Avoid duplicating multi-GB blobs already on the same filesystem
                    os.link(actual_src, part)
                except OSError:
                    shutil.copy2(actual_src, part)
                os.replace(part, dest)
        register_layer(db, sha, None, dest.stat().st_size, kind=img_kind)
        set_image_ref(db, name, sha)
        return sha
    finally:
        if tmp_flat and tmp_flat.exists():
            tmp_flat.unlink(missing_ok=True)


def publish_oci_archive(
    paths: CellsPaths,
    db: Database,
    *,
    archive_path: Path,
    publish_name: str,
) -> str:
    """Publish a finished container OCI archive into the content-addressed cache."""
    return import_image(paths, db, publish_name, archive_path, kind="oci")


def publish_overlay(
    paths: CellsPaths,
    db: Database,
    *,
    overlay_path: Path,
    base_sha256: str | None,
    publish_name: str,
    keep_layers: bool,
    bundle_base_path: Path | None = None,
) -> str:
    """Publish a finished VM overlay into the cache (layered with relative backing or flattened)."""
    validate_cache_name(publish_name, "cache.publish")
    paths.cache_images.mkdir(parents=True, exist_ok=True)
    paths.staging.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".publish-", suffix=".qcow2", dir=paths.staging)
    os.close(fd)
    staged = Path(tmp_name)
    tmp_src: Path | None = None
    try:
        parent_sha: str | None = None
        if keep_layers and base_sha256:
            shutil.copy2(overlay_path, staged)
            subprocess.run(
                [
                    "qemu-img",
                    "rebase",
                    "-u",
                    "-b",
                    f"{base_sha256}.qcow2",
                    "-F",
                    "qcow2",
                    str(staged),
                ],
                check=True,
                capture_output=True,
            )
            parent_sha = base_sha256
        else:
            convert_src = overlay_path
            abs_backing: Path | None = None
            if base_sha256:
                abs_backing = image_path(paths.cache_images, base_sha256, "qcow2")
            elif bundle_base_path is not None:
                abs_backing = bundle_base_path
            if abs_backing is not None and abs_backing.is_file():
                fd2, tmp2 = tempfile.mkstemp(prefix=".publish-src-", suffix=".qcow2", dir=paths.staging)
                os.close(fd2)
                tmp_src = Path(tmp2)
                shutil.copy2(overlay_path, tmp_src)
                subprocess.run(
                    [
                        "qemu-img",
                        "rebase",
                        "-u",
                        "-b",
                        str(abs_backing),
                        "-F",
                        "qcow2",
                        str(tmp_src),
                    ],
                    check=True,
                    capture_output=True,
                )
                convert_src = tmp_src
            subprocess.run(
                ["qemu-img", "convert", "-O", "qcow2", str(convert_src), str(staged)],
                check=True,
                capture_output=True,
            )
            parent_sha = None
        sha = sha256_qcow2(staged)
        dest = image_path(paths.cache_images, sha, "qcow2")
        with image_lock(paths.cache_images, sha):
            if not dest.exists():
                os.replace(staged, dest)
            else:
                staged.unlink(missing_ok=True)
        register_layer(db, sha, parent_sha, dest.stat().st_size, kind="qcow2")
        set_image_ref(db, publish_name, sha)
        return sha
    finally:
        if staged.exists():
            staged.unlink(missing_ok=True)
        if tmp_src and tmp_src.exists():
            tmp_src.unlink(missing_ok=True)


def _active_pinned_shas(db: Database) -> set[str]:
    pinned: set[str] = set()
    with db._lock:
        rows = db.conn.execute(
            """SELECT image_sha256, manifest_json FROM jobs
               WHERE state IN ('queued','staging','running','collecting')"""
        ).fetchall()
    for img_sha, mjson in rows:
        if img_sha:
            pinned.update(layer_chain(db, str(img_sha)))
        try:
            m = JobManifest.from_dict(__import__("json").loads(mjson))
            if m.image_from.startswith("cache:"):
                try:
                    sha, _ = resolve_cache_ref(db, m.image_from)
                    if sha:
                        pinned.update(layer_chain(db, sha))
                except FileNotFoundError:
                    pass
        except Exception:
            pass
    return pinned


def refcount_ok_to_evict(db: Database, sha256: str) -> bool:
    with db._lock:
        if db.conn.execute("SELECT 1 FROM image_refs WHERE sha256=?", (sha256,)).fetchone():
            return False
        if db.conn.execute("SELECT 1 FROM image_layers WHERE parent_sha256=?", (sha256,)).fetchone():
            return False
    if sha256 in _active_pinned_shas(db):
        return False
    return True


def _cache_files(cache: Path) -> list[Path]:
    out = [p for p in cache.glob("*.qcow2") if p.is_file()]
    out += [p for p in cache.glob("*.oci.tar") if p.is_file()]
    return out


def _sha_from_filename(name: str) -> str:
    if name.endswith(".oci.tar"):
        return name[:-8]
    if name.endswith(".qcow2"):
        return name[:-6]
    return name


def gc_paths(paths: CellsPaths, db: Database, *, max_gb: float | None = None) -> list[str]:
    """Fixed-point ref-counted LRU garbage collection of unreferenced layers."""
    removed: list[str] = []
    cache = paths.cache_images
    cache.mkdir(parents=True, exist_ok=True)
    budget_bytes = None if max_gb is None else int(max_gb * (1 << 30))

    while True:
        if budget_bytes is not None:
            total = sum(f.stat().st_size for f in _cache_files(cache))
            if total <= budget_bytes:
                break
        with db._lock:
            rows = db.conn.execute(
                "SELECT sha256, last_used_at, kind FROM image_layers ORDER BY last_used_at ASC"
            ).fetchall()
        known_shas = [str(r[0]) for r in rows]
        disk_shas = [_sha_from_filename(p.name) for p in sorted(_cache_files(cache), key=lambda x: x.stat().st_mtime)]
        candidates = known_shas + [s for s in disk_shas if s not in set(known_shas)]

        evicted_this_round = False
        for sha in candidates:
            if not refcount_ok_to_evict(db, sha):
                continue
            with image_lock(cache, sha):
                image_path(cache, sha, "qcow2").unlink(missing_ok=True)
                image_path(cache, sha, "oci").unlink(missing_ok=True)
            with db.transaction():
                db.conn.execute("DELETE FROM image_layers WHERE sha256=?", (sha,))
            removed.append(sha)
            evicted_this_round = True
            if budget_bytes is not None:
                total = sum(f.stat().st_size for f in _cache_files(cache))
                if total <= budget_bytes:
                    break
        if not evicted_this_round:
            break
    return removed


def gc_blobs(paths: CellsPaths, db: Database, *, min_age_sec: float = 3600.0) -> list[str]:
    """Remove blobs not referenced by any non-terminal job and older than min_age_sec."""
    cutoff = time.time() - min_age_sec
    removed: list[str] = []
    with db._lock:
        pinned = {
            str(r[0])
            for r in db.conn.execute(
                """SELECT DISTINCT jb.sha256 FROM job_blobs jb
                   JOIN jobs j ON j.id = jb.job_id
                   WHERE j.state IN ('queued','staging','running','collecting')"""
            )
        }
        rows = db.conn.execute("SELECT sha256, created_at FROM blobs").fetchall()
    for sha, created_at in rows:
        sha_s = str(sha)
        if sha_s in pinned or float(created_at) > cutoff:
            continue
        paths.blob_path(sha_s).unlink(missing_ok=True)
        with db.transaction():
            db.conn.execute("DELETE FROM job_blobs WHERE sha256=?", (sha_s,))
            db.conn.execute("DELETE FROM blobs WHERE sha256=?", (sha_s,))
        removed.append(sha_s)
    return removed
