#!/usr/bin/env python3
"""Phase 4: image cache relative backing layers, flattened publish, fixed-point ref-counted GC."""

import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from cells.cache import (
    delete_image_ref,
    gc_paths,
    image_path,
    import_image,
    layer_chain,
    publish_overlay,
    qemu_backing_relative,
    refcount_ok_to_evict,
    register_layer,
    set_image_ref,
)
from cells.db import Database
from cells.paths import CellsPaths
from cells.schema import parse_job_toml


class Phase4(unittest.TestCase):
    def test_fixed_point_refcounted_gc_and_active_job_pin(self):
        with tempfile.TemporaryDirectory() as d:
            paths = CellsPaths(Path(d))
            db = Database(paths)
            parents = {"a" * 64: None, "b" * 64: "a" * 64, "c" * 64: "b" * 64}
            for sha, parent in parents.items():
                p = image_path(paths.cache_images, sha)
                p.write_bytes(b"qcow2-" + sha.encode())
                register_layer(db, sha, parent, p.stat().st_size)
            set_image_ref(db, "test/chain", "c" * 64)

            self.assertEqual(layer_chain(db, "c" * 64), ["a" * 64, "b" * 64, "c" * 64])
            # Nothing evicted while ref exists
            self.assertEqual(gc_paths(paths, db, max_gb=0), [])

            # Active queued job referencing cache:test/chain pins all ancestors even if ref is removed
            m = parse_job_toml(b'[job]\nid="pin-job"\n[image]\nfrom="cache:test/chain"\n')
            db.insert_job(m, job_id="pin-job")
            db.update_job_state("pin-job", "running", host="desktop", image_sha256="c" * 64)
            delete_image_ref(db, "test/chain")
            self.assertFalse(refcount_ok_to_evict(db, "c" * 64))
            self.assertFalse(refcount_ok_to_evict(db, "a" * 64))
            self.assertEqual(gc_paths(paths, db, max_gb=0), [])

            # Once job finishes, fixed-point GC reclaims c, b, AND a in one pass
            db.update_job_state("pin-job", "succeeded", exit_code=0)
            removed = gc_paths(paths, db, max_gb=0)
            self.assertEqual(set(removed), {"a" * 64, "b" * 64, "c" * 64})
            self.assertEqual(list(paths.cache_images.glob("*.qcow2")), [])

    @unittest.skipUnless(shutil.which("qemu-img"), "qemu-img not installed")
    def test_qemu_img_layered_and_flattened_publish(self):
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            paths = CellsPaths(tmp / "cells")
            db = Database(paths)

            # Create real base qcow2 and import it
            raw_base = tmp / "base.qcow2"
            subprocess.run(["qemu-img", "create", "-q", "-f", "qcow2", str(raw_base), "16M"], check=True)
            base_sha = import_image(paths, db, "test/base", raw_base)

            # Create overlay referencing base via an absolute path (simulating worker overlay)
            overlay = tmp / "disk.qcow2"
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
                    str(image_path(paths.cache_images, base_sha)),
                    str(overlay),
                    "16M",
                ],
                check=True,
            )

            # 1) Layered publish -> relative backing file (<base_sha>.qcow2), NOT absolute!
            layer_sha = publish_overlay(
                paths,
                db,
                overlay_path=overlay,
                base_sha256=base_sha,
                publish_name="test/layer-a",
                keep_layers=True,
            )
            backing = qemu_backing_relative(image_path(paths.cache_images, layer_sha))
            self.assertEqual(backing, f"{base_sha}.qcow2")
            self.assertEqual(layer_chain(db, layer_sha), [base_sha, layer_sha])

            # 2) Flattened publish -> NO backing file
            flat_sha = publish_overlay(
                paths,
                db,
                overlay_path=overlay,
                base_sha256=base_sha,
                publish_name="test/flat-a",
                keep_layers=False,
            )
            self.assertIsNone(qemu_backing_relative(image_path(paths.cache_images, flat_sha)))
            self.assertEqual(layer_chain(db, flat_sha), [flat_sha])


if __name__ == "__main__":
    unittest.main()
