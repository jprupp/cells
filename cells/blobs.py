from __future__ import annotations

import hashlib
import os
import tempfile
from pathlib import Path
from typing import BinaryIO

from cells.db import Database
from cells.paths import CellsPaths
from cells.schema import SHA256_RE, ValidationError


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def hash_bundle_files(bundle_dir: Path, *, skip: frozenset[str] | None = None) -> dict[str, str]:
    skip = skip or frozenset()
    out: dict[str, str] = {}
    for p in sorted(bundle_dir.rglob("*")):
        if not p.is_file() or p.name in skip:
            continue
        rel = str(p.relative_to(bundle_dir)).replace("\\", "/")
        out[rel] = sha256_file(p)
    return out


def ingest_blob_bytes(paths: CellsPaths, db: Database, expected_sha256: str, data: bytes) -> Path:
    if not SHA256_RE.match(expected_sha256):
        raise ValidationError(f"invalid sha256: {expected_sha256!r}")
    actual = hashlib.sha256(data).hexdigest()
    if actual != expected_sha256:
        raise ValidationError(f"blob sha256 mismatch: expected {expected_sha256}, got {actual}")
    dest = paths.blob_path(expected_sha256)
    paths.blobs.mkdir(parents=True, exist_ok=True)
    if not dest.exists():
        fd, tmp = tempfile.mkstemp(prefix=".blob-", dir=paths.blobs)
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
            os.replace(tmp, dest)
        except Exception:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
    db.register_blob(expected_sha256, dest.stat().st_size)
    return dest


def ingest_blob_stream(
    paths: CellsPaths,
    db: Database,
    expected_sha256: str,
    stream: BinaryIO,
    length: int,
) -> Path:
    if not SHA256_RE.match(expected_sha256):
        raise ValidationError(f"invalid sha256: {expected_sha256!r}")
    if length < 0:
        raise ValidationError("negative content length")
    dest = paths.blob_path(expected_sha256)
    paths.blobs.mkdir(parents=True, exist_ok=True)
    h = hashlib.sha256()
    remaining = length
    fd, tmp = tempfile.mkstemp(prefix=".blob-", dir=paths.blobs)
    try:
        with os.fdopen(fd, "wb") as out:
            while remaining > 0:
                chunk = stream.read(min(1 << 20, remaining))
                if not chunk:
                    raise ValidationError("unexpected EOF while reading blob")
                h.update(chunk)
                out.write(chunk)
                remaining -= len(chunk)
        actual = h.hexdigest()
        if actual != expected_sha256:
            raise ValidationError(f"blob sha256 mismatch: expected {expected_sha256}, got {actual}")
        if not dest.exists():
            os.replace(tmp, dest)
        else:
            os.unlink(tmp)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    db.register_blob(expected_sha256, dest.stat().st_size)
    return dest


def ingest_blob_file(paths: CellsPaths, db: Database, src: Path) -> str:
    sha = sha256_file(src)
    dest = paths.blob_path(sha)
    paths.blobs.mkdir(parents=True, exist_ok=True)
    if not dest.exists():
        with src.open("rb") as f:
            ingest_blob_stream(paths, db, sha, f, src.stat().st_size)
    else:
        db.register_blob(sha, dest.stat().st_size)
    return sha
