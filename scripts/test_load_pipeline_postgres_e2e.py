"""Synthetic Stage 3 PostgreSQL integration test; creates/drops only a test DB."""
from __future__ import annotations

import csv
import hashlib
import json
import os
import shutil
import sys
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg

ROOT = Path(__file__).resolve().parents[1]
HANDOVER_CREATED_AT_BASE = datetime(2026, 1, 1, tzinfo=timezone.utc)
HANDOVER_COUNTER = 0
sys.path.insert(0, str(ROOT))
from smartstock_pipeline.db import DatabaseConfig, connect  # noqa: E402
from smartstock_pipeline.load_pipeline import DATASETS, LoadError, load_pipeline  # noqa: E402


def read_env(path: Path) -> dict[str, str]:
    stat = path.stat()
    if stat.st_uid != os.getuid() or stat.st_mode & 0o077:
        raise RuntimeError(".env must be owner-only and mode 0600")
    values = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            values[key] = value
    return values


def make_handover(
    path: Path, *, label: str, orphan: bool = False, invalid_price: bool = False,
    duplicate_product: bool = False,
    include_new_product: bool = False,
    source_snapshot_created_at: str | None = None,
) -> None:
    path.mkdir(mode=0o700)
    global HANDOVER_COUNTER
    HANDOVER_COUNTER += 1
    transformation_created_at = (
        HANDOVER_CREATED_AT_BASE + timedelta(seconds=HANDOVER_COUNTER)
    ).isoformat().replace("+00:00", "Z")
    if source_snapshot_created_at is None:
        source_snapshot_created_at = transformation_created_at
    manifest = {
        "schema_version": "1",
        "run_id": f"TRF-{label}",
        "parent_run_id": "RUN-synthetic-parent",
        "batch_id": f"BATCH-{label}",
        "batch_window": "initial_baseline",
        "snapshot_type": "FULL_CUMULATIVE",
        "source_snapshot_created_at": source_snapshot_created_at,
        "created_at": transformation_created_at,
        "status": "SUCCESS",
        "datasets": {},
    }
    rows = {
        "dim_product": [[1, f"Synthetic {label}", "Demo", "not-a-price" if invalid_price else "2.50", 3, "active", "2026-01-01 00:00:00"]],
        "dim_order": [[10, 99, "2026-01-02", "SYNTHETIC", "5.1234"]],
        "fact_order_item": [[20, 10, 999 if orphan else 1, "2026-01-02", "SYNTHETIC", "1.25", "2.50", "3.13"]],
        "fact_inventory_snapshot": [],
        "fact_stock_movement": [],
        "agg_monthly_product_demand": [["2026-01", 1, "1.25", "SLOW_MOVING"]],
        "agg_monthly_order_sales": [["2026-01", 1, "5.1234"]],
        "agg_monthly_product_movement": [],
        "agg_annual_stock_in": [],
    }
    if include_new_product:
        rows["dim_product"].append(
            [3, f"Synthetic new {label}", "Demo", "4.25", 2, "active", "2026-01-02 00:00:00"]
        )
    if duplicate_product:
        rows["dim_product"].append([1, f"Synthetic duplicate {label}", "Demo", "2.50", 3, "active", "2026-01-01 00:00:00"])
    for dataset in DATASETS:
        filename = dataset.name + ".csv"
        output = path / filename
        with output.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(dataset.columns)
            writer.writerows(rows[dataset.name])
        manifest["datasets"][dataset.name] = {
            "file": filename,
            "columns": list(dataset.columns),
            "record_count": len(rows[dataset.name]),
            "sha256": hashlib.sha256(output.read_bytes()).hexdigest(),
        }
    empty_datasets = sorted(name for name, dataset_rows in rows.items() if not dataset_rows)
    empty_review = {
        "status": "REVIEWED" if empty_datasets else "NOT_REQUIRED",
        "empty_datasets": empty_datasets,
        "acknowledged_empty_datasets": empty_datasets,
        "reviewer": "synthetic-e2e-reviewer" if empty_datasets else None,
        "review_note": "Synthetic E2E fixture acknowledges declared zero-row outputs." if empty_datasets else None,
        "invalid_dataset_names": [],
        "duplicate_acknowledgments": False,
    }
    manifest["empty_output_datasets_needing_review"] = empty_datasets
    manifest["empty_dataset_review"] = empty_review
    manifest_path = path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
    (path / "acceptance.json").write_text(json.dumps({
        "decision": "APPROVED",
        "run_id": manifest["run_id"],
        "batch_id": manifest["batch_id"],
        "manifest_sha256": hashlib.sha256(manifest_path.read_bytes()).hexdigest(),
        "empty_output_datasets_needing_review": empty_datasets,
        "empty_dataset_review": empty_review,
    }), encoding="utf-8")
    for item in path.iterdir():
        item.chmod(0o600)


def make_conflicting_handover(source: Path, path: Path) -> None:
    """Create a changed, still internally valid manifest reusing one batch ID."""
    shutil.copytree(source, path)
    product_file = path / "dim_product.csv"
    with product_file.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.reader(stream))
    rows[1][1] = "Synthetic changed"
    with product_file.open("w", encoding="utf-8", newline="") as stream:
        csv.writer(stream, lineterminator="\n").writerows(rows)
    manifest_path = path / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["run_id"] = "TRF-corrected-content"
    manifest["datasets"]["dim_product"]["sha256"] = hashlib.sha256(product_file.read_bytes()).hexdigest()
    manifest_path.write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
    acceptance = json.loads((path / "acceptance.json").read_text(encoding="utf-8"))
    acceptance["run_id"] = manifest["run_id"]
    acceptance["manifest_sha256"] = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
    (path / "acceptance.json").write_text(json.dumps(acceptance), encoding="utf-8")
    for item in path.iterdir():
        item.chmod(0o600)


def load_options(app: DatabaseConfig, scratch: Path) -> dict[str, Any]:
    raw_paths = os.environ.get("SMARTSTOCK_TEST_STORAGE_PATHS", "")
    storage_paths = [Path(item) for item in raw_paths.split(os.pathsep) if item]
    try:
        minimum_free_bytes = int(os.environ.get("SMARTSTOCK_TEST_MIN_FREE_BYTES", "0"))
    except ValueError as exc:
        raise RuntimeError("SMARTSTOCK_TEST_MIN_FREE_BYTES must be a positive integer") from exc
    if not storage_paths or minimum_free_bytes <= 0:
        raise RuntimeError(
            "Set SMARTSTOCK_TEST_STORAGE_PATHS and a positive SMARTSTOCK_TEST_MIN_FREE_BYTES "
            "for the disposable PostgreSQL target filesystem"
        )
    return {
        "config": app,
        "storage_check_paths": storage_paths,
        "minimum_free_bytes": minimum_free_bytes,
        "log_dir": scratch / "loader-logs",
    }


def main() -> int:
    env_path = Path(os.environ.get("SMARTSTOCK_TEST_ENV_FILE", "/root/tmp/SmartStock_Pipeline/.env"))
    env = read_env(env_path)
    if env.get("SMARTSTOCK_DB_HOST") not in {"127.0.0.1", "localhost"}:
        raise RuntimeError("Refusing non-loopback PostgreSQL host")
    if env.get("SMARTSTOCK_DB_NAME") != "smartstock_pipeline":
        raise RuntimeError("Refusing unexpected base database; expected smartstock_pipeline")
    port = int(env.get("SMARTSTOCK_DB_PORT", "15432"))
    app_user = env["SMARTSTOCK_DB_USER"]
    app_password = env["SMARTSTOCK_DB_PASSWORD"]
    admin_password = env["POSTGRES_ADMIN_PASSWORD"]
    test_db = f"smartstock_pipeline_test_{datetime.now().strftime('%Y%m%d%H%M%S')}_{uuid.uuid4().hex[:8]}"
    if not test_db.startswith("smartstock_pipeline_test_"):
        raise RuntimeError("Disposable database name safety check failed")
    admin = DatabaseConfig("127.0.0.1", port, "postgres", "postgres", admin_password, 5)
    app = DatabaseConfig("127.0.0.1", port, test_db, app_user, app_password, 5)
    scratch = ROOT / ".test-load-scratch" / uuid.uuid4().hex
    scratch.mkdir(parents=True, mode=0o700)
    created = False
    try:
        load_kwargs = load_options(app, scratch)
        with psycopg.connect(host=admin.host, port=admin.port, dbname=admin.dbname, user=admin.user, password=admin_password, connect_timeout=5, autocommit=True) as conn:
            exists = conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (test_db,)).fetchone()
            if exists:
                raise RuntimeError("Unique disposable database unexpectedly exists; refusing to reuse it")
            conn.execute(psycopg.sql.SQL("CREATE DATABASE {} OWNER {}").format(psycopg.sql.Identifier(test_db), psycopg.sql.Identifier(app_user)))
            created = True
        with psycopg.connect(host=app.host, port=app.port, dbname=app.dbname, user=app.user, password=app.password, connect_timeout=5) as conn:
            schema_sql = (ROOT / "db" / "warehouse_schema.sql").read_text(encoding="utf-8")
            conn.execute(psycopg.sql.SQL(schema_sql), prepare=False)
            conn.execute("INSERT INTO warehouse.dim_product (product_id, product_name, unit_price, batch_id) VALUES (1, 'Legacy synthetic', 2.50, 'legacy'), (2, 'Stale synthetic', 1.25, 'legacy')")
            conn.execute("INSERT INTO warehouse.dim_order (order_id, order_date, order_status, reported_total_amount, batch_id) VALUES (10, '2026-01-02', 'SYNTHETIC', 5.00, 'legacy'), (11, '2025-12-02', 'SYNTHETIC', 2.50, 'legacy')")
            conn.execute("INSERT INTO warehouse.fact_order_item (order_item_id, order_id, product_id, order_date, order_status, quantity, unit_price, line_amount, batch_id) VALUES (20, 10, 1, '2026-01-02', 'SYNTHETIC', 2, 2.50, 5.00, 'legacy'), (21, 11, 2, '2025-12-02', 'SYNTHETIC', 1, 1.25, 1.25, 'legacy')")
            conn.execute("INSERT INTO warehouse.agg_monthly_product_demand (order_month, product_id, quantity_sold, batch_id) VALUES ('2026-01', 1, 2, 'legacy'), ('2025-12', 2, 1, 'legacy')")
            conn.execute("INSERT INTO warehouse.agg_monthly_order_sales (order_month, order_count, sales_amount, batch_id) VALUES ('2026-01', 1, 5.00, 'legacy')")
            for legacy_type in (
                "ALTER TABLE warehouse.dim_order ALTER COLUMN reported_total_amount TYPE NUMERIC(12,2)",
                "ALTER TABLE warehouse.fact_order_item ALTER COLUMN quantity TYPE INTEGER",
                "ALTER TABLE warehouse.agg_monthly_product_demand ALTER COLUMN quantity_sold TYPE INTEGER",
                "ALTER TABLE warehouse.agg_monthly_order_sales ALTER COLUMN sales_amount TYPE NUMERIC(12,2)",
            ):
                conn.execute(legacy_type)
            conn.execute(psycopg.sql.SQL(schema_sql), prepare=False)  # widen legacy precision types
            for table_name, column_name in (
                ("dim_order", "reported_total_amount"),
                ("fact_order_item", "quantity"),
                ("agg_monthly_product_demand", "quantity_sold"),
                ("agg_monthly_order_sales", "sales_amount"),
            ):
                actual_type = conn.execute(
                    "SELECT format_type(atttypid, atttypmod) FROM pg_attribute "
                    "WHERE attrelid = %s::regclass AND attname = %s",
                    (f"warehouse.{table_name}", column_name),
                ).fetchone()
                assert actual_type == ("numeric",), (table_name, column_name, actual_type)
            assert conn.execute("SELECT reported_total_amount FROM warehouse.dim_order WHERE order_id = 10").fetchone() == (Decimal("5.00"),)
            assert conn.execute("SELECT quantity FROM warehouse.fact_order_item WHERE order_item_id = 20").fetchone() == (Decimal("2"),)
            assert conn.execute("SELECT quantity_sold FROM warehouse.agg_monthly_product_demand WHERE order_month = '2026-01' AND product_id = 1").fetchone() == (Decimal("2"),)
            assert conn.execute("SELECT sales_amount FROM warehouse.agg_monthly_order_sales WHERE order_month = '2026-01'").fetchone() == (Decimal("5.00"),)
            conn.execute(psycopg.sql.SQL(schema_sql), prepare=False)  # DDL remains idempotent
            conn.execute(
                """INSERT INTO pipeline_audit.load_runs
                   (load_run_id, batch_id, transformation_run_id, manifest_sha256,
                    code_version, status, started_at)
                   VALUES ('LOAD-legacy-watermark', 'BATCH-legacy-watermark', 'TRF-legacy', %s,
                           'legacy-test', 'SUCCESS', %s)""",
                ("a" * 64, datetime.now(timezone.utc)),
            )
            conn.execute(
                "ALTER TABLE pipeline_audit.committed_batches "
                "DROP COLUMN source_snapshot_created_at, DROP COLUMN transformation_created_at"
            )
            conn.execute(
                """INSERT INTO pipeline_audit.committed_batches
                   (batch_id, manifest_sha256, transformation_run_id, load_run_id, committed_at)
                   VALUES ('BATCH-legacy-watermark', %s, 'TRF-legacy', 'LOAD-legacy-watermark', %s)""",
                ("b" * 64, datetime.now(timezone.utc)),
            )
            conn.execute(psycopg.sql.SQL(schema_sql), prepare=False)  # migrate legacy watermark columns
            migrated_columns = conn.execute(
                "SELECT attname, format_type(atttypid, atttypmod) "
                "FROM pg_attribute WHERE attrelid = 'pipeline_audit.committed_batches'::regclass "
                "AND attname IN ('source_snapshot_created_at', 'transformation_created_at') "
                "AND NOT attisdropped ORDER BY attname"
            ).fetchall()
            assert migrated_columns == [
                ("source_snapshot_created_at", "timestamp with time zone"),
                ("transformation_created_at", "timestamp with time zone"),
            ]
            assert conn.execute(
                "SELECT source_snapshot_created_at, transformation_created_at "
                "FROM pipeline_audit.committed_batches WHERE batch_id = 'BATCH-legacy-watermark'"
            ).fetchone() == (None, None)

        legacy = scratch / "legacy-missing-watermark"
        make_handover(legacy, label="legacy-check")
        try:
            load_pipeline(legacy, **load_kwargs)
        except LoadError as exc:
            assert "Out-of-order batch" in str(exc)
        else:
            raise AssertionError("Legacy committed snapshot without a watermark was replaced")
        with psycopg.connect(host=app.host, port=app.port, dbname=app.dbname, user=app.user, password=app_password, connect_timeout=5) as conn:
            legacy_failure = conn.execute(
                "SELECT status, validation_report FROM pipeline_audit.load_runs "
                "WHERE batch_id = 'BATCH-legacy-check' ORDER BY started_at DESC LIMIT 1"
            ).fetchone()
            assert legacy_failure is not None
            assert legacy_failure[0] == "FAILED"
            assert any(entry.get("check_id") == "L-PRE-08" and entry.get("result") == "FAIL" for entry in legacy_failure[1])
            conn.execute("DELETE FROM pipeline_audit.committed_batches WHERE batch_id = 'BATCH-legacy-watermark'")
            conn.execute("DELETE FROM pipeline_audit.load_runs WHERE load_run_id = 'LOAD-legacy-watermark'")

        good = scratch / "good"
        bad = scratch / "bad"
        make_handover(good, label="initial")
        result = load_pipeline(good, **load_kwargs)
        assert result["status"] == "SUCCESS"
        assert result["code_version"]
        assert result["records_loaded"]["dim_product"] == 1
        post_checks = [item for item in result["validation_report"] if item["check_id"].startswith("L-POST-")]
        assert {item["check_id"] for item in post_checks} >= {
            "L-POST-01", "L-POST-02", "L-POST-03", "L-POST-04", "L-POST-05", "L-POST-06"
        }
        assert all(item["result"] == "PASS" and item["severity"] == "CRITICAL" for item in post_checks)
        with psycopg.connect(host=app.host, port=app.port, dbname=app.dbname, user=app.user, password=app.password, connect_timeout=5) as conn:
            assert conn.execute("SELECT product_name FROM warehouse.dim_product").fetchone() == ("Synthetic initial",)
            assert conn.execute("SELECT COUNT(*) FROM warehouse.fact_order_item").fetchone() == (1,)
            assert conn.execute("SELECT quantity, line_amount FROM warehouse.fact_order_item").fetchone() == (Decimal("1.25"), Decimal("3.13"))
            assert conn.execute("SELECT quantity_sold FROM warehouse.agg_monthly_product_demand").fetchone() == (Decimal("1.25"),)
            assert conn.execute("SELECT reported_total_amount FROM warehouse.dim_order").fetchone() == (Decimal("5.1234"),)
            assert conn.execute("SELECT sales_amount FROM warehouse.agg_monthly_order_sales").fetchone() == (Decimal("5.1234"),)
            audit = conn.execute("SELECT status, batch_id, code_version FROM pipeline_audit.load_runs WHERE load_run_id = %s", (result["run_id"],)).fetchone()
            assert audit == ("SUCCESS", "BATCH-initial", result["code_version"])
            product_log = conn.execute("SELECT records_inserted, records_updated, records_deleted, records_loaded FROM pipeline_audit.load_table_log WHERE load_run_id = %s AND table_name = 'dim_product'", (result["run_id"],)).fetchone()
            assert product_log == (0, 1, 1, 1)
            assert conn.execute("SELECT COUNT(*) FROM warehouse.dim_product WHERE product_id = 2").fetchone() == (0,)
            assert conn.execute("SELECT COUNT(*) FROM warehouse.fact_order_item WHERE order_item_id = 21").fetchone() == (0,)
            success_counts = conn.execute(
                "SELECT records_received, records_loaded, records_rejected, records_unprocessed, records_rolled_back "
                "FROM pipeline_audit.load_table_log WHERE load_run_id = %s", (result["run_id"],)
            ).fetchall()
            assert len(success_counts) == 9
            assert all(received == loaded + rejected and unprocessed == rolled_back == rejected == 0
                       for received, loaded, rejected, unprocessed, rolled_back in success_counts)
            assert conn.execute("SELECT manifest_sha256 FROM pipeline_audit.committed_batches WHERE batch_id = 'BATCH-initial'").fetchone()[0] == result["manifest_sha256"]
        duplicate = load_pipeline(good, **load_kwargs)
        assert duplicate["status"] == "SKIPPED_DUPLICATE"
        assert duplicate["records_loaded"]["dim_product"] == 0
        with psycopg.connect(host=app.host, port=app.port, dbname=app.dbname, user=app.user, password=app.password, connect_timeout=5) as conn:
            assert conn.execute("SELECT COUNT(*) FROM pipeline_audit.committed_batches WHERE batch_id = 'BATCH-initial'").fetchone() == (1,)
            assert conn.execute("SELECT status FROM pipeline_audit.load_runs WHERE load_run_id = %s", (duplicate["run_id"],)).fetchone() == ("SKIPPED_DUPLICATE",)
        changed = scratch / "changed"
        make_conflicting_handover(good, changed)
        try:
            load_pipeline(changed, **load_kwargs)
        except LoadError as exc:
            assert "different manifest" in str(exc)
        else:
            raise AssertionError("Modified content reused an existing batch ID")
        with psycopg.connect(host=app.host, port=app.port, dbname=app.dbname, user=app.user, password=app.password, connect_timeout=5) as conn:
            conflict_run = conn.execute("SELECT status FROM pipeline_audit.load_runs WHERE batch_id = 'BATCH-initial' ORDER BY started_at DESC LIMIT 1").fetchone()
            assert conflict_run == ("FAILED",)
            assert conn.execute("SELECT product_name FROM warehouse.dim_product").fetchone() == ("Synthetic initial",)
        make_handover(bad, label="invalid", orphan=True)
        try:
            load_pipeline(bad, **load_kwargs)
        except LoadError as exc:
            assert "Staged row validation rejected input records" in str(exc)
        else:
            raise AssertionError("Orphan fact row unexpectedly loaded")
        with psycopg.connect(host=app.host, port=app.port, dbname=app.dbname, user=app.user, password=app.password, connect_timeout=5) as conn:
            assert conn.execute("SELECT product_name FROM warehouse.dim_product").fetchone() == ("Synthetic initial",)
            assert conn.execute("SELECT COUNT(*) FROM warehouse.fact_order_item").fetchone() == (1,)
            failed_run = conn.execute("SELECT status, error_code FROM pipeline_audit.load_runs WHERE batch_id = 'BATCH-invalid' ORDER BY started_at DESC LIMIT 1").fetchone()
            assert failed_run == ("FAILED", "LoadError")
            failed_load_id_row = conn.execute("SELECT load_run_id FROM pipeline_audit.load_runs WHERE batch_id = 'BATCH-invalid' ORDER BY started_at DESC LIMIT 1").fetchone()
            assert failed_load_id_row is not None
            failed_load_id = failed_load_id_row[0]
            failed_counts = conn.execute(
                "SELECT records_received, records_loaded, records_rejected, records_unprocessed, records_rolled_back "
                "FROM pipeline_audit.load_table_log WHERE load_run_id = %s AND status = 'FAILED'", (failed_load_id,)
            ).fetchall()
            assert len(failed_counts) == 9
            assert all(received == loaded + rejected + unprocessed + rolled_back
                       for received, loaded, rejected, unprocessed, rolled_back in failed_counts)
            assert conn.execute(
                "SELECT records_rejected, records_unprocessed FROM pipeline_audit.load_table_log "
                "WHERE load_run_id = %s AND table_name = 'fact_order_item'", (failed_load_id,)
            ).fetchone() == (1, 0)
            validation = conn.execute("SELECT validation_report FROM pipeline_audit.load_runs WHERE batch_id = 'BATCH-invalid' ORDER BY started_at DESC LIMIT 1").fetchone()[0]
            orphan = next(item for entry in validation for item in entry.get("rejected_records", []))
            assert orphan["load_run_id"] == conn.execute("SELECT load_run_id FROM pipeline_audit.load_runs WHERE batch_id = 'BATCH-invalid' ORDER BY started_at DESC LIMIT 1").fetchone()[0]
            assert orphan["table_name"] == "fact_order_item"
            assert orphan["source_file"] == "fact_order_item.csv"
            assert orphan["source_record_number"] == 1
            assert orphan["record_key"] == {"order_item_id": 20}
            assert orphan["reason_code"] == "ORPHAN_FOREIGN_KEY"
            assert "999" not in json.dumps(validation)
            assert "Synthetic invalid" not in json.dumps(validation)

        bad_type = scratch / "bad-type"
        make_handover(bad_type, label="bad-type", invalid_price=True)
        try:
            load_pipeline(bad_type, **load_kwargs)
        except LoadError as exc:
            assert "Typed staging COPY" in str(exc)
        else:
            raise AssertionError("Invalid numeric input unexpectedly loaded")
        with psycopg.connect(host=app.host, port=app.port, dbname=app.dbname, user=app.user, password=app.password, connect_timeout=5) as conn:
            assert conn.execute("SELECT product_name FROM warehouse.dim_product").fetchone() == ("Synthetic initial",)
            validation = conn.execute("SELECT validation_report FROM pipeline_audit.load_runs WHERE batch_id = 'BATCH-bad-type' ORDER BY started_at DESC LIMIT 1").fetchone()[0]
            entry = next(item for item in validation if item["check_id"] == "L-PRE-03" and item["result"] == "FAIL")
            rejected = entry["rejected_records"][0]
            assert rejected["source_file"] == "dim_product.csv"
            assert rejected["source_line_number"] == 2
            assert rejected["field"] == "unit_price"
            assert rejected["error_code"] == "22P02"
            assert "not-a-price" not in json.dumps(validation)

        duplicate_keys = scratch / "duplicate-keys"
        make_handover(duplicate_keys, label="duplicate-keys", duplicate_product=True)
        try:
            load_pipeline(duplicate_keys, **load_kwargs)
        except LoadError as exc:
            assert "Staged row validation rejected input records" in str(exc)
        else:
            raise AssertionError("Duplicate staged primary keys unexpectedly loaded")
        with psycopg.connect(host=app.host, port=app.port, dbname=app.dbname, user=app.user, password=app.password, connect_timeout=5) as conn:
            assert conn.execute("SELECT product_name FROM warehouse.dim_product").fetchone() == ("Synthetic initial",)
            validation = conn.execute("SELECT validation_report FROM pipeline_audit.load_runs WHERE batch_id = 'BATCH-duplicate-keys' ORDER BY started_at DESC LIMIT 1").fetchone()[0]
            duplicates = [item for entry in validation for item in entry.get("rejected_records", [])]
            assert [item["source_record_number"] for item in duplicates] == [1, 2]
            assert all(item["record_key"] == {"product_id": 1} for item in duplicates)
            assert all(item["reason_code"] == "DUPLICATE_PRIMARY_KEY" for item in duplicates)
            assert "Synthetic duplicate duplicate-keys" not in json.dumps(validation)
        newer = scratch / "newer"
        make_handover(
            newer, label="newer",
            include_new_product=True,
            source_snapshot_created_at="2026-01-02T00:00:00Z",
        )
        newer_manifest = json.loads((newer / "manifest.json").read_text(encoding="utf-8"))
        newer_result = load_pipeline(newer, **load_kwargs)
        assert newer_result["status"] == "SUCCESS"
        with psycopg.connect(host=app.host, port=app.port, dbname=app.dbname, user=app.user, password=app_password, connect_timeout=5) as conn:
            stored_order = conn.execute(
                "SELECT source_snapshot_created_at, transformation_created_at "
                "FROM pipeline_audit.committed_batches WHERE batch_id = 'BATCH-newer'"
            ).fetchone()
            assert stored_order == (
                datetime.fromisoformat(newer_manifest["source_snapshot_created_at"].replace("Z", "+00:00")),
                datetime.fromisoformat(newer_manifest["created_at"].replace("Z", "+00:00")),
            )
            assert conn.execute("SELECT product_name FROM warehouse.dim_product WHERE product_id = 1").fetchone() == ("Synthetic newer",)
            assert conn.execute("SELECT product_name FROM warehouse.dim_product WHERE product_id = 3").fetchone() == ("Synthetic new newer",)
            newer_product_log = conn.execute(
                "SELECT records_inserted, records_updated, records_deleted, records_loaded "
                "FROM pipeline_audit.load_table_log WHERE load_run_id = %s AND table_name = 'dim_product'",
                (newer_result["run_id"],),
            ).fetchone()
            assert newer_product_log == (1, 1, 0, 2)

        older = scratch / "older"
        make_handover(
            older, label="older",
            source_snapshot_created_at="2025-12-31T23:59:59Z",
        )
        try:
            load_pipeline(older, **load_kwargs)
        except LoadError as exc:
            assert "Out-of-order batch" in str(exc)
        else:
            raise AssertionError("Older source snapshot unexpectedly replaced the newer committed batch")
        with psycopg.connect(host=app.host, port=port, dbname=test_db, user=app_user, password=app_password, connect_timeout=5) as conn:
            assert conn.execute("SELECT product_name FROM warehouse.dim_product WHERE product_id = 1").fetchone() == ("Synthetic newer",)
            assert conn.execute("SELECT product_name FROM warehouse.dim_product WHERE product_id = 3").fetchone() == ("Synthetic new newer",)
            assert conn.execute(
                "SELECT status FROM pipeline_audit.load_runs WHERE batch_id = 'BATCH-older' ORDER BY started_at DESC LIMIT 1"
            ).fetchone() == ("FAILED",)
        print("snapshot ordering: newer cumulative batch accepted; older source snapshot rejected with warehouse state preserved")

        print("synthetic PostgreSQL loader E2E: snapshot committed; duplicate skipped/rejected; FK and typed-COPY row references audited without rejected values; prior snapshot preserved")
        return 0
    finally:
        if created:
            with psycopg.connect(host=admin.host, port=admin.port, dbname=admin.dbname, user=admin.user, password=admin.password, connect_timeout=5, autocommit=True) as conn:
                conn.execute(psycopg.sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(psycopg.sql.Identifier(test_db)))
            with connect(admin) as conn:
                if conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (test_db,)).fetchone():
                    raise AssertionError("Disposable PostgreSQL test database was not removed")
        import shutil
        shutil.rmtree(scratch, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
