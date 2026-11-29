from __future__ import annotations

import csv
import hashlib
import json
import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, cast
from unittest.mock import patch

from smartstock_pipeline.load_pipeline import (
    DATASETS, REQUIRED_COLUMNS, LoadError, _code_version, _validate_snapshot_order, validate_handover,
)


class LoadHandoverTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.manifest: dict[str, object] = {
            "schema_version": "1",
            "run_id": "TRF-test-run",
            "parent_run_id": "RUN-test-parent",
            "batch_id": "BATCH-test-001",
            "batch_window": "initial_baseline",
            "snapshot_type": "FULL_CUMULATIVE",
            "source_snapshot_created_at": "2026-01-01T00:00:00Z",
            "created_at": "2026-01-01T00:00:01Z",
            "status": "SUCCESS",
            "datasets": {},
        }
        for dataset in DATASETS:
            filename = f"{dataset.name}.csv"
            path = self.root / filename
            with path.open("w", encoding="utf-8", newline="") as stream:
                writer = csv.writer(stream)
                writer.writerow(dataset.columns)
                if dataset.name == "dim_product":
                    writer.writerow([1, "Synthetic item", "Demo", "2.50", 3, "active", "2026-01-01 00:00:00"])
            self.manifest["datasets"][dataset.name] = {
                "file": filename,
                "columns": list(dataset.columns),
                "record_count": 1 if dataset.name == "dim_product" else 0,
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            }
        manifest_path = self.root / "manifest.json"
        manifest_path.write_text(json.dumps(self.manifest), encoding="utf-8")
        digest = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
        (self.root / "acceptance.json").write_text(json.dumps({
            "decision": "APPROVED",
            "run_id": self.manifest["run_id"],
            "batch_id": self.manifest["batch_id"],
            "manifest_sha256": digest,
        }), encoding="utf-8")

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_code_version_uses_explicit_deployment_identifier(self) -> None:
        with patch.dict(os.environ, {"SMARTSTOCK_PIPELINE_CODE_VERSION": "release-test-7"}):
            self.assertEqual(_code_version(), "release-test-7")

    def test_snapshot_order_rejects_a_stale_transformation_watermark(self) -> None:
        class Cursor:
            def execute(self, *_args: object) -> "Cursor":
                return self

            def fetchone(self) -> tuple[datetime, datetime]:
                watermark = datetime(2026, 1, 1, tzinfo=timezone.utc)
                return watermark, watermark

        manifest = {
            "source_snapshot_created_at": "2026-01-02T00:00:00Z",
            "created_at": "2025-12-31T23:00:00Z",
        }
        with self.assertRaisesRegex(LoadError, "timestamps do not advance"):
            _validate_snapshot_order(cast(Any, Cursor()), manifest)

    def refresh_hash(self, dataset_name: str) -> None:
        entry = self.manifest["datasets"][dataset_name]
        path = self.root / entry["file"]
        entry["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
        (self.root / "manifest.json").write_text(json.dumps(self.manifest), encoding="utf-8")
        acceptance_path = self.root / "acceptance.json"
        acceptance = json.loads(acceptance_path.read_text(encoding="utf-8"))
        acceptance["manifest_sha256"] = hashlib.sha256((self.root / "manifest.json").read_bytes()).hexdigest()
        acceptance_path.write_text(json.dumps(acceptance), encoding="utf-8")

    def test_valid_handover_requires_all_nine_files_and_returns_counts(self) -> None:
        manifest, paths, counts, digest = validate_handover(self.root)
        self.assertEqual(manifest["batch_id"], "BATCH-test-001")
        self.assertEqual(len(paths), 9)
        self.assertEqual(counts["dim_product"], 1)
        self.assertEqual(counts["dim_order"], 0)
        self.assertEqual(len(digest), 64)

    def test_source_snapshot_timestamp_must_be_timezone_aware(self) -> None:
        self.manifest["source_snapshot_created_at"] = "2026-01-01T00:00:00"
        manifest_path = self.root / "manifest.json"
        manifest_path.write_text(json.dumps(self.manifest), encoding="utf-8")
        acceptance_path = self.root / "acceptance.json"
        acceptance = json.loads(acceptance_path.read_text(encoding="utf-8"))
        acceptance["manifest_sha256"] = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
        acceptance_path.write_text(json.dumps(acceptance), encoding="utf-8")
        with self.assertRaisesRegex(LoadError, "source_snapshot_created_at.*timezone-aware"):
            validate_handover(self.root)

    def test_source_snapshot_timestamp_is_required(self) -> None:
        del self.manifest["source_snapshot_created_at"]
        manifest_path = self.root / "manifest.json"
        manifest_path.write_text(json.dumps(self.manifest), encoding="utf-8")
        acceptance_path = self.root / "acceptance.json"
        acceptance = json.loads(acceptance_path.read_text(encoding="utf-8"))
        acceptance["manifest_sha256"] = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
        acceptance_path.write_text(json.dumps(acceptance), encoding="utf-8")
        with self.assertRaisesRegex(LoadError, "source_snapshot_created_at"):
            validate_handover(self.root)

    def test_required_field_contract_covers_only_declared_dataset_columns(self) -> None:
        declared = {dataset.name: set(dataset.columns) for dataset in DATASETS}
        self.assertEqual(set(REQUIRED_COLUMNS), set(declared))
        for dataset, required in REQUIRED_COLUMNS.items():
            self.assertTrue(required)
            self.assertTrue(set(required) <= declared[dataset], dataset)

    def test_unapproved_or_incremental_snapshot_is_rejected(self) -> None:
        acceptance = json.loads((self.root / "acceptance.json").read_text())
        acceptance["decision"] = "MANUAL REVIEW"
        (self.root / "acceptance.json").write_text(json.dumps(acceptance))
        with self.assertRaisesRegex(LoadError, "APPROVED"):
            validate_handover(self.root)

    def test_missing_file_is_not_treated_as_empty(self) -> None:
        (self.root / "agg_annual_stock_in.csv").unlink()
        with self.assertRaisesRegex(LoadError, "Dataset file is missing"):
            validate_handover(self.root)

    def test_missing_input_directory_is_reported_as_load_error(self) -> None:
        missing = self.root / "does-not-exist"
        with self.assertRaisesRegex(LoadError, "Input directory does not exist"):
            validate_handover(missing)

    def test_checksum_mismatch_is_rejected(self) -> None:
        with (self.root / "dim_product.csv").open("a") as stream:
            stream.write("2,Another synthetic item,Demo,1.00,0,active,2026-01-02 00:00:00\n")
        with self.assertRaisesRegex(LoadError, "checksum"):
            validate_handover(self.root)

    def test_count_mismatch_is_rejected(self) -> None:
        entry = self.manifest["datasets"]["dim_product"]
        entry["record_count"] = 0
        (self.root / "manifest.json").write_text(json.dumps(self.manifest))
        acceptance = json.loads((self.root / "acceptance.json").read_text())
        acceptance["manifest_sha256"] = hashlib.sha256((self.root / "manifest.json").read_bytes()).hexdigest()
        (self.root / "acceptance.json").write_text(json.dumps(acceptance))
        with self.assertRaisesRegex(LoadError, "record count"):
            validate_handover(self.root)

    def test_manifest_path_traversal_is_rejected(self) -> None:
        self.manifest["datasets"]["dim_product"]["file"] = "../dim_product.csv"
        (self.root / "manifest.json").write_text(json.dumps(self.manifest))
        acceptance = json.loads((self.root / "acceptance.json").read_text())
        acceptance["manifest_sha256"] = hashlib.sha256((self.root / "manifest.json").read_bytes()).hexdigest()
        (self.root / "acceptance.json").write_text(json.dumps(acceptance))
        with self.assertRaisesRegex(LoadError, "file name"):
            validate_handover(self.root)

    def test_manifest_rejects_unknown_or_missing_dataset(self) -> None:
        del self.manifest["datasets"]["dim_product"]
        (self.root / "manifest.json").write_text(json.dumps(self.manifest))
        acceptance = json.loads((self.root / "acceptance.json").read_text())
        acceptance["manifest_sha256"] = hashlib.sha256((self.root / "manifest.json").read_bytes()).hexdigest()
        (self.root / "acceptance.json").write_text(json.dumps(acceptance))
        with self.assertRaisesRegex(LoadError, "exactly all nine"):
            validate_handover(self.root)


if __name__ == "__main__":
    unittest.main()
