# Author: Kim Eduard Saludes (project owner; original suite tracked in Git history)
# Additional test changes: Codie (AI assistant), 2026-12-13
# Date: 2026-12-13
# Test Suite: Stage 3 Load and Handover
# Description: Validate handovers, staging checks, warehouse inserts, and audit safeguards.

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import stat
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock, patch

import smartstock_pipeline.load_pipeline as load_module
from smartstock_pipeline.db import DatabaseConfig, DatabaseConnectionError
from smartstock_pipeline.load_pipeline import (
    DATASETS, REQUIRED_COLUMNS, LoadError, _assert_target_schema, _check_storage_capacity, _code_version,
    _affected_tables, _change_counts, _duplicate_key_rejections, _failed_table_counts,
    _delete_missing_staged_dataset, _insert_staged_dataset, _load_pipeline_attempt,
    _postload_checks, _safe_error_code, _update_staged_dataset,
    _secure_load_log_dir, _transaction, _validate_rows, _validate_snapshot_order,
    _write_load_log, validate_handover,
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
        empty_datasets = sorted(
            name for name, item in self.manifest["datasets"].items()
            if item["record_count"] == 0
        )
        empty_review = {
            "status": "REVIEWED" if empty_datasets else "NOT_REQUIRED",
            "empty_datasets": empty_datasets,
            "acknowledged_empty_datasets": empty_datasets,
            "reviewer": "synthetic-reviewer" if empty_datasets else None,
            "review_note": "Synthetic test fixture acknowledges the declared zero-row outputs." if empty_datasets else None,
            "invalid_dataset_names": [],
            "duplicate_acknowledgments": False,
        }
        self.manifest["empty_output_datasets_needing_review"] = empty_datasets
        self.manifest["empty_dataset_review"] = empty_review
        manifest_path = self.root / "manifest.json"
        manifest_path.write_text(json.dumps(self.manifest), encoding="utf-8")
        digest = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
        (self.root / "acceptance.json").write_text(json.dumps({
            "decision": "APPROVED",
            "run_id": self.manifest["run_id"],
            "batch_id": self.manifest["batch_id"],
            "manifest_sha256": digest,
            "empty_output_datasets_needing_review": empty_datasets,
            "empty_dataset_review": empty_review,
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

    def test_empty_datasets_require_matching_reviewer_acknowledgment(self) -> None:
        acceptance_path = self.root / "acceptance.json"
        acceptance = json.loads(acceptance_path.read_text(encoding="utf-8"))
        acceptance.pop("empty_dataset_review")
        acceptance.pop("empty_output_datasets_needing_review")
        acceptance_path.write_text(json.dumps(acceptance), encoding="utf-8")

        with self.assertRaisesRegex(LoadError, "L-PRE-11"):
            validate_handover(self.root)

    def test_target_schema_match_is_checked_with_mocked_catalog_rows(self) -> None:
        class Cursor:
            def __init__(self) -> None:
                self.rows: list[tuple] = []

            def execute(self, query: str, params: tuple | None = None) -> "Cursor":
                if "information_schema.tables" in query:
                    self.rows = [("warehouse", dataset.name) for dataset in DATASETS]
                    return self
                if params is None:
                    raise AssertionError("Expected a target table name for catalog columns")
                dataset = next(item for item in DATASETS if item.name == params[0])
                definitions = {
                    part.split(" ", 1)[0]: part.split(" ", 1)[1]
                    for part in dataset.definition.split(", ")
                }
                definitions.update({"batch_id": "TEXT", "loaded_at": "TIMESTAMPTZ"})
                type_rows = []
                for column, definition in definitions.items():
                    if definition == "INTEGER":
                        info = ("integer", None, None, None)
                    elif definition == "TEXT":
                        info = ("text", None, None, None)
                    elif definition == "DATE":
                        info = ("date", None, None, None)
                    elif definition == "TIMESTAMP":
                        info = ("timestamp without time zone", None, None, None)
                    elif definition == "TIMESTAMPTZ":
                        info = ("timestamp with time zone", None, None, None)
                    elif definition == "NUMERIC":
                        info = ("numeric", None, None, None)
                    elif definition.startswith("NUMERIC("):
                        precision, scale = map(int, definition[8:-1].split(","))
                        info = ("numeric", None, precision, scale)
                    elif definition == "CHAR(7)":
                        info = ("character", 7, None, None)
                    else:
                        raise AssertionError(f"Unexpected test schema type: {definition}")
                    type_rows.append((column, *info))
                self.rows = type_rows
                return self

            def fetchall(self) -> list[tuple]:
                return self.rows

        _assert_target_schema(cast(Any, Cursor()))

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

    def test_storage_capacity_check_records_each_required_filesystem(self) -> None:
        report = _check_storage_capacity(self.root, [self.root], 1)

        self.assertEqual(report["check_id"], "L-PRE-07")
        self.assertEqual(report["severity"], "CRITICAL")
        self.assertEqual(report["result"], "PASS")
        self.assertEqual(len(report["filesystems"]), 2)
        self.assertTrue(all(item["available_bytes"] >= 1 for item in report["filesystems"]))

    def test_storage_capacity_failure_is_critical(self) -> None:
        with patch.object(load_module.shutil, "disk_usage", return_value=SimpleNamespace(free=0)):
            with self.assertRaisesRegex(LoadError, "below the operator-approved reserve"):
                _check_storage_capacity(self.root, [self.root], 1)

    def test_private_load_log_directory_and_file_permissions(self) -> None:
        directory = _secure_load_log_dir(self.root / "load-logs")
        path = _write_load_log(directory, "LOAD-test", {"status": "STARTED"})

        self.assertEqual(stat.S_IMODE(directory.stat().st_mode), 0o700)
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        self.assertEqual(json.loads(path.read_text(encoding="utf-8"))["status"], "STARTED")

    def test_failure_log_helpers_preserve_counts_without_copying_row_values(self) -> None:
        class SqlStateFailure(Exception):
            sqlstate = "23505"

        context = {
            "counts": {"fact_order_item": 3, "dim_product": 2},
            "rows_written": {"dim_product": 1},
            "report": [{
                "rejected_records": [
                    {"table_name": "fact_order_item", "source_record_number": 2, "record_key": {"order_item_id": 20}},
                    {"table_name": "fact_order_item", "source_record_number": 2, "record_key": {"order_item_id": 20}},
                ],
            }],
        }
        summary = _failed_table_counts({
            "fact_order_item": {"received": 3},
            "dim_product": {"received": 2},
        }, context)

        self.assertEqual(_safe_error_code(SqlStateFailure()), "23505")
        self.assertEqual(_safe_error_code(LoadError("sanitized")), "LoadError")
        self.assertEqual(_affected_tables(context), ["fact_order_item"])
        self.assertEqual(summary["fact_order_item"], {
            "received": 3, "loaded": 0, "rejected": 1, "unprocessed": 2, "rolled_back": 0,
        })
        self.assertEqual(summary["dim_product"], {
            "received": 2, "loaded": 0, "rejected": 0, "unprocessed": 1, "rolled_back": 1,
        })
        self.assertNotIn("record_key", repr(summary))

    def test_existing_warehouse_rows_are_classified_as_insert_update_delete(self) -> None:
        class Result:
            def __init__(self, value: int) -> None:
                self.value = value

            def fetchone(self) -> tuple[int]:
                return (self.value,)

        class Cursor:
            def __init__(self, values: list[int]) -> None:
                self.values = iter(values)

            def execute(self, *_args: object) -> Result:
                return Result(next(self.values))

        dataset = next(item for item in DATASETS if item.name == "dim_product")
        existing = _change_counts(cast(Any, Cursor([1, 2])), dataset, incoming=2)
        new = _change_counts(cast(Any, Cursor([0, 0])), dataset, incoming=2)

        self.assertEqual(existing, {
            "records_inserted": 1,
            "records_updated": 1,
            "records_deleted": 1,
        })
        self.assertEqual(new, {
            "records_inserted": 2,
            "records_updated": 0,
            "records_deleted": 0,
        })

    def test_missing_required_stage_value_is_rejected_with_a_locator_only(self) -> None:
        class Cursor:
            def __init__(self) -> None:
                self.calls = 0
                self.rows: list[tuple[int, int]] = []

            def execute(self, *_args: object) -> "Cursor":
                self.calls += 1
                self.rows = [(2, 1)] if self.calls == 3 else []
                return self

            def fetchall(self) -> list[tuple[int, int]]:
                return self.rows

        rejected = _validate_rows(cast(Any, Cursor()), "LOAD-unit")

        self.assertEqual(len(rejected), 1)
        self.assertEqual(rejected[0]["reason_code"], "REQUIRED_FIELD_NULL")
        self.assertEqual(rejected[0]["record_key"], {"product_id": 1})
        self.assertNotIn("value", rejected[0])

    def test_duplicate_primary_key_is_rejected_with_a_locator_only(self) -> None:
        class Cursor:
            def execute(self, *_args: object) -> "Cursor":
                return self

            def fetchall(self) -> list[tuple[int, int, int]]:
                return [(3, 1, 2)]

        dataset = next(item for item in DATASETS if item.name == "dim_product")
        rejected = _duplicate_key_rejections(cast(Any, Cursor()), dataset, "LOAD-duplicate")

        self.assertEqual(len(rejected), 1)
        self.assertEqual(rejected[0]["reason_code"], "DUPLICATE_PRIMARY_KEY")
        self.assertEqual(rejected[0]["source_record_number"], 3)
        self.assertEqual(rejected[0]["record_key"], {"product_id": 1})
        self.assertEqual(rejected[0]["duplicate_occurrences"], 2)
        self.assertNotIn("value", rejected[0])

    def test_orphan_foreign_key_is_rejected_without_exposing_row_values(self) -> None:
        class Cursor:
            def __init__(self) -> None:
                self.rows: list[tuple[int, int]] = []

            def execute(self, query: Any, *_args: object) -> "Cursor":
                text = query.as_string(None) if hasattr(query, "as_string") else str(query)
                self.rows = (
                    [(4, 20)]
                    if "LEFT JOIN" in text and '"stage_dim_order"' in text
                    else []
                )
                return self

            def fetchall(self) -> list[tuple[int, int]]:
                return self.rows

        rejected = _validate_rows(cast(Any, Cursor()), "LOAD-orphan")
        orphans = [item for item in rejected if item["reason_code"] == "ORPHAN_FOREIGN_KEY"]

        self.assertEqual(len(orphans), 1)
        self.assertEqual(orphans[0]["table_name"], "fact_order_item")
        self.assertEqual(orphans[0]["field"], "order_id")
        self.assertEqual(orphans[0]["source_record_number"], 4)
        self.assertEqual(orphans[0]["record_key"], {"order_item_id": 20})
        self.assertNotIn("value", orphans[0])

    def test_valid_staging_rows_pass_all_preinsert_integrity_checks(self) -> None:
        class Cursor:
            rowcount = 1

            def execute(self, *_args: object) -> "Cursor":
                return self

            def fetchall(self) -> list[tuple]:
                return []

        cursor = Cursor()
        rejected = _validate_rows(cast(Any, cursor), "LOAD-valid")
        dataset = next(item for item in DATASETS if item.name == "dim_product")
        inserted = _insert_staged_dataset(cast(Any, cursor), dataset, "BATCH-valid")

        self.assertEqual(rejected, [])
        self.assertEqual(inserted, 1)

    def test_postload_validation_passes_all_six_critical_checks(self) -> None:
        class Cursor:
            def execute(self, *_args: object) -> "Cursor":
                return self

            def fetchone(self) -> tuple[int]:
                return (0,)

        counts = {dataset.name: 0 for dataset in DATASETS}
        checks = _postload_checks(cast(Any, Cursor()), counts)

        self.assertEqual([item["check_id"] for item in checks], [
            "L-POST-01", "L-POST-02", "L-POST-03", "L-POST-04", "L-POST-05", "L-POST-06",
        ])
        self.assertTrue(all(item["result"] == "PASS" for item in checks))

    def test_warehouse_insert_uses_parameterized_batch_and_reports_inserted_rows(self) -> None:
        cursor = MagicMock()
        cursor.rowcount = 1
        dataset = next(item for item in DATASETS if item.name == "dim_product")

        inserted = _insert_staged_dataset(cursor, dataset, "BATCH-unit")
        query, params = cursor.execute.call_args.args

        self.assertEqual(inserted, 1)
        self.assertIn('INSERT INTO warehouse."dim_product"', query.as_string(None))
        self.assertIn("WHERE NOT EXISTS", query.as_string(None))
        self.assertEqual(params, ("BATCH-unit",))

    def test_existing_rows_are_updated_and_new_rows_alone_are_inserted(self) -> None:
        cursor = MagicMock()
        dataset = next(item for item in DATASETS if item.name == "dim_product")

        def execute(query: Any, *_args: object) -> MagicMock:
            text = query.as_string(None)
            cursor.rowcount = 2 if text.startswith("UPDATE warehouse.") else 1
            return cursor

        cursor.execute.side_effect = execute
        updated = _update_staged_dataset(cursor, dataset, "BATCH-merge")
        update_query, update_params = cursor.execute.call_args_list[0].args
        inserted = _insert_staged_dataset(cursor, dataset, "BATCH-merge")
        insert_query, insert_params = cursor.execute.call_args_list[1].args

        self.assertEqual(updated, 2)
        self.assertIn('UPDATE warehouse."dim_product" AS target', update_query.as_string(None))
        self.assertIn('FROM "stage_dim_product" AS staged', update_query.as_string(None))
        self.assertEqual(update_params, ("BATCH-merge",))
        self.assertEqual(inserted, 1)
        self.assertIn("WHERE NOT EXISTS", insert_query.as_string(None))
        self.assertIn('target."product_id" = staged."product_id"', insert_query.as_string(None))
        self.assertEqual(insert_params, ("BATCH-merge",))

    def test_full_snapshot_delete_removes_only_keys_absent_from_stage(self) -> None:
        cursor = MagicMock()
        cursor.rowcount = 1
        dataset = next(item for item in DATASETS if item.name == "dim_product")

        deleted = _delete_missing_staged_dataset(cursor, dataset)
        query = cursor.execute.call_args.args[0].as_string(None)

        self.assertEqual(deleted, 1)
        self.assertIn('DELETE FROM warehouse."dim_product" AS target', query)
        self.assertIn("WHERE NOT EXISTS", query)
        self.assertIn('target."product_id" = staged."product_id"', query)

    def test_mocked_load_attempt_stages_expected_record_and_returns_success(self) -> None:
        _, paths, counts, _ = validate_handover(self.root)

        class Transaction:
            def __enter__(self) -> "Transaction":
                return self

            def __exit__(self, *_args: object) -> bool:
                return False

        class CopyContext:
            def __init__(self, record: dict[str, Any]) -> None:
                self.record = record

            def __enter__(self) -> "CopyContext":
                return self

            def __exit__(self, *_args: object) -> bool:
                return False

            def write(self, chunk: bytes) -> None:
                self.record["writes"].append(chunk)

        class Cursor:
            def __init__(self) -> None:
                self.rowcount = 0
                self.fetch_result: tuple | None = None
                self.executed: list[tuple[str, tuple | None]] = []
                self.copies: list[dict[str, Any]] = []

            def __enter__(self) -> "Cursor":
                return self

            def __exit__(self, *_args: object) -> bool:
                return False

            def execute(self, query: Any, params: tuple | None = None) -> "Cursor":
                text = query.as_string(None) if hasattr(query, "as_string") else str(query)
                self.executed.append((text, params))
                self.rowcount = 0
                self.fetch_result = None
                if "SELECT manifest_sha256 FROM pipeline_audit.committed_batches" in text:
                    self.fetch_result = None
                elif "SELECT COUNT(*) FROM warehouse." in text:
                    table = next(name for name in counts if f'warehouse."{name}"' in text)
                    self.fetch_result = (counts[table],)
                elif "SELECT EXISTS" in text:
                    self.fetch_result = (False,)
                if "INSERT INTO warehouse." in text:
                    table = next(name for name in counts if f'warehouse."{name}"' in text)
                    self.rowcount = counts[table]
                return self

            def fetchone(self) -> tuple | None:
                return self.fetch_result

            def fetchall(self) -> list[tuple]:
                return []

            def copy(self, query: Any) -> CopyContext:
                record = {"query": query.as_string(None), "writes": []}
                self.copies.append(record)
                return CopyContext(record)

        class Connection:
            def __init__(self, cursor: Cursor) -> None:
                self._cursor = cursor
                self.closed = False

            def transaction(self) -> Transaction:
                return Transaction()

            def cursor(self) -> Cursor:
                return self._cursor

            def close(self) -> None:
                self.closed = True

        cursor = Cursor()
        connection = Connection(cursor)
        with (
            patch.object(load_module, "connect", return_value=connection),
            patch.object(load_module, "_assert_audit_schema"),
            patch.object(load_module, "_assert_target_schema"),
            patch.object(load_module, "_assert_permissions"),
            patch.object(load_module, "_validate_snapshot_order", return_value="synthetic timestamps advance"),
            patch.object(load_module, "_validate_rows", return_value=[]),
            patch.object(load_module, "_change_counts", side_effect=lambda _c, d, n: {
                "records_inserted": n if d.name == "dim_product" else 0,
                "records_updated": 0,
                "records_deleted": 0,
            }),
            patch.object(load_module, "_postload_checks", return_value=[
                {"check_id": f"L-POST-{index}", "severity": "CRITICAL", "result": "PASS"}
                for index in range(1, 7)
            ]),
            patch.object(load_module, "_audit_table_counts"),
        ):
            result = _load_pipeline_attempt(self.root)

        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(result["records_loaded"], counts)
        self.assertTrue(connection.closed)
        self.assertEqual(len(cursor.copies), len(DATASETS))
        product_copy = next(item for item in cursor.copies if '"stage_dim_product"' in item["query"])
        self.assertIn(b"Synthetic item", b"".join(product_copy["writes"]))
        insertions = [(query, params) for query, params in cursor.executed
                      if "INSERT INTO warehouse." in query]
        self.assertEqual(len(insertions), len(DATASETS))
        product_insert, product_params = next(item for item in insertions if 'warehouse."dim_product"' in item[0])
        self.assertIn('FROM "stage_dim_product"', product_insert)
        self.assertEqual(product_params, ("BATCH-test-001",))
        empty_check = next(item for item in result["validation_report"] if item["check_id"] == "L-PRE-11")
        self.assertEqual(empty_check["result"], "PASS")

    def test_database_connection_failure_occurs_before_any_warehouse_insert(self) -> None:
        with (
            patch.object(load_module, "connect", side_effect=DatabaseConnectionError("synthetic unavailable")) as connect,
            patch.object(load_module, "_insert_staged_dataset") as insert,
        ):
            with self.assertRaises(DatabaseConnectionError):
                _load_pipeline_attempt(
                    self.root,
                    config=DatabaseConfig("127.0.0.1", 15432, "test", "loader", "unused"),
                )

        connect.assert_called_once()
        insert.assert_not_called()

    def test_insertion_failure_triggers_transaction_rollback(self) -> None:
        class FakeConnection:
            rolled_back = False

            class Transaction:
                def __init__(self, owner: "FakeConnection") -> None:
                    self.owner = owner

                def __enter__(self):
                    return self

                def __exit__(self, exc_type, _exc, _traceback):
                    self.owner.rolled_back = exc_type is not None
                    return False

            def transaction(self) -> "FakeConnection.Transaction":
                return self.Transaction(self)

        connection = FakeConnection()
        dataset = next(item for item in DATASETS if item.name == "dim_product")

        class FailingCursor:
            rowcount = 0

            def execute(self, *_args: object) -> None:
                raise RuntimeError("synthetic insert failure")

        with self.assertRaisesRegex(RuntimeError, "synthetic insert failure"):
            with _transaction(cast(Any, connection)):
                _insert_staged_dataset(cast(Any, FailingCursor()), dataset, "BATCH-unit")

        self.assertTrue(connection.rolled_back)

    def test_cli_returns_failure_response_for_an_insertion_error(self) -> None:
        stderr = io.StringIO()
        config = DatabaseConfig("127.0.0.1", 15432, "synthetic", "loader", "unused")
        with (
            patch.object(load_module, "_load_env_file", return_value=config),
            patch.object(load_module, "load_pipeline", side_effect=LoadError("synthetic insertion failure")) as loader,
            patch("sys.stderr", stderr),
        ):
            exit_code = load_module.main([
                "--input-dir", str(self.root),
                "--env-file", str(self.root / ".env"),
                "--storage-check-path", str(self.root),
                "--minimum-free-bytes", "1",
                "--log-dir", str(self.root / "logs"),
            ])

        self.assertEqual(exit_code, 1)
        self.assertIn("load failed:", stderr.getvalue())
        loader.assert_called_once()


if __name__ == "__main__":
    unittest.main()
