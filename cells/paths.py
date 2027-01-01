from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class CellsPaths:
    root: Path

    @property
    def state_dir(self) -> Path:
        return self.root / "state"

    @property
    def db_path(self) -> Path:
        return self.state_dir / "cells.db"

    @property
    def blobs(self) -> Path:
        return self.root / "blobs"

    @property
    def store(self) -> Path:
        return self.root / "store"

    @property
    def cache_images(self) -> Path:
        return self.root / "cache" / "images"

    @property
    def staging(self) -> Path:
        return self.root / "staging"

    @property
    def local_spool(self) -> Path:
        return self.root / "local-spool"

    def ensure_layout(self) -> None:
        for p in (
            self.state_dir,
            self.blobs,
            self.store,
            self.cache_images,
            self.staging,
            self.local_spool,
        ):
            p.mkdir(parents=True, exist_ok=True)

    def job_store(self, job_id: str) -> Path:
        return self.store / job_id

    def job_outputs(self, job_id: str) -> Path:
        return self.job_store(job_id) / "outputs"

    def blob_path(self, sha256: str) -> Path:
        return self.blobs / sha256
