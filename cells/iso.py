from __future__ import annotations

import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path

from cells.remote_runner import safe_extract_tar


def _mkiso_bin() -> str:
    for name in ("genisoimage", "mkisofs"):
        found = shutil.which(name)
        if found:
            return found
    raise FileNotFoundError("neither genisoimage nor mkisofs is installed")


def make_iso(src_dir: Path, iso_path: Path, volid: str) -> Path:
    iso_path.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        [_mkiso_bin(), "-quiet", "-output", str(iso_path), "-volid", volid, "-r", "-J", str(src_dir)],
        check=True,
        capture_output=True,
    )
    return iso_path


def build_cidata_iso(user_data_path: Path, job_id: str, out_iso: Path) -> Path:
    """Build a cloud-init NoCloud cidata ISO with a unique per-job instance-id."""
    with tempfile.TemporaryDirectory(prefix=f"cidata-{job_id}-") as tmp:
        d = Path(tmp)
        shutil.copy2(user_data_path, d / "user-data")
        (d / "meta-data").write_text(
            f"instance-id: cells-{job_id}\nlocal-hostname: cells-{job_id}\n",
            encoding="utf-8",
        )
        return make_iso(d, out_iso, "cidata")


def _extract_iso_rockridge(iso_path: Path, dest_dir: Path) -> None:
    """Extract all regular files from a RockRidge ISO using isoinfo (no root/mount)."""
    listing = subprocess.run(
        ["isoinfo", "-R", "-f", "-i", str(iso_path)],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    entries = [line.strip() for line in listing.splitlines() if line.strip().startswith("/")]
    # Identify directories as prefixes of deeper paths
    entry_set = set(entries)
    dir_prefixes: set[str] = set()
    for e in entries:
        parts = e.strip("/").split("/")
        for i in range(1, len(parts)):
            dir_prefixes.add("/" + "/".join(parts[:i]))
    for e in sorted(entry_set):
        rel = e.lstrip("/")
        if not rel or ".." in Path(rel).parts:
            continue
        target = dest_dir / rel
        if e in dir_prefixes:
            target.mkdir(parents=True, exist_ok=True)
            continue
        proc = subprocess.run(
            ["isoinfo", "-R", "-x", e, "-i", str(iso_path)],
            capture_output=True,
        )
        if proc.returncode != 0:
            continue
        # isoinfo returns empty output for empty directories as well; check -l if needed
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(proc.stdout)


def build_inputs_iso_with_outputs(
    base_inputs_iso: Path | None,
    parent_outputs: dict[str, Path],
    out_iso: Path,
) -> Path:
    """Merge optional base inputs.iso + parent outputs under needs/<parent-id>/ into JOB_INPUTS ISO."""
    with tempfile.TemporaryDirectory(prefix="cells-inputs-") as tmp:
        stage = Path(tmp) / "inputs"
        stage.mkdir(parents=True, exist_ok=True)
        if base_inputs_iso and base_inputs_iso.is_file():
            _extract_iso_rockridge(base_inputs_iso, stage)
        for parent_id, out_dir in sorted(parent_outputs.items()):
            if out_dir.is_dir():
                dst = stage / "needs" / parent_id
                shutil.copytree(out_dir, dst, dirs_exist_ok=True)
        return make_iso(stage, out_iso, "JOB_INPUTS")


def build_inputs_tar_with_outputs(
    base_inputs_tar: Path | None,
    parent_outputs: dict[str, Path],
    out_tar: Path,
) -> Path:
    """Merge optional base inputs.tar + parent outputs under needs/<parent-id>/ into a tar archive."""
    out_tar.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="cells-inputs-tar-") as tmp:
        stage = Path(tmp) / "inputs"
        stage.mkdir(parents=True, exist_ok=True)
        if base_inputs_tar and base_inputs_tar.is_file():
            safe_extract_tar(base_inputs_tar, stage)
        for parent_id, out_dir in sorted(parent_outputs.items()):
            if out_dir.is_dir():
                dst = stage / "needs" / parent_id
                shutil.copytree(out_dir, dst, dirs_exist_ok=True)
        with tarfile.open(out_tar, "w") as tf:
            for p in sorted(stage.rglob("*")):
                rel = str(p.relative_to(stage)).replace("\\", "/")
                tf.add(p, arcname=rel, recursive=False)
    return out_tar
