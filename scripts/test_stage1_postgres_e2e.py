from __future__ import annotations

"""Run an isolated PostgreSQL end-to-end test of the Stage 1 incremental pipeline.

This creates and drops only a uniquely named disposable database on the configured
SmartStock Pipeline PostgreSQL server. All inserted records are synthetic.
"""

import csv
import json
import os
import shlex
import stat
import sys
import tempfile
import uuid
from pathlib import Path
from typing import Any, cast

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import psycopg
from psycopg import sql

from smartstock_pipeline.db import DatabaseConfig, connect
from smartstock_pipeline.acceptance import review_batch
from smartstock_pipeline.incremental_pipeline import IncrementalPipelineError, run_incremental_pipeline
from smartstock_pipeline.validate_contract import CONTRACTS
from smartstock_pipeline.load_pipeline import DATASETS, load_pipeline
from smartstock_pipeline.transform import run_transformation

DATABASE_PREFIX = "smartstock_pipeline_test_"
ENV_FILE = Path(os.environ.get("SMARTSTOCK_TEST_ENV_FILE", ROOT / ".env"))


def _load_settings(path: Path) -> tuple[DatabaseConfig, str]:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode):
        raise RuntimeError("Environment file must be a regular file")
    if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) & 0o077:
        raise RuntimeError("Environment file must be owner-only")

    allowed = {
        "SMARTSTOCK_DB_HOST",
        "SMARTSTOCK_DB_PORT",
        "SMARTSTOCK_DB_NAME",
        "SMARTSTOCK_DB_USER",
        "SMARTSTOCK_DB_PASSWORD",
        "SMARTSTOCK_DB_CONNECT_TIMEOUT",
        "POSTGRES_ADMIN_PASSWORD",
    }
    values: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, raw_value = line.split("=", 1)
        key = key.strip()
        if key not in allowed:
            continue
        parsed = shlex.split(raw_value.strip(), comments=False, posix=True)
        if len(parsed) != 1 or not parsed[0]:
            raise RuntimeError("Environment file has an invalid value format")
        values[key] = parsed[0]

    required = {
        "SMARTSTOCK_DB_HOST",
        "SMARTSTOCK_DB_NAME",
        "SMARTSTOCK_DB_USER",
        "SMARTSTOCK_DB_PASSWORD",
        "POSTGRES_ADMIN_PASSWORD",
    }
    missing = required - values.keys()
    if missing:
        raise RuntimeError("Environment file is missing required connection settings")

    app_config = DatabaseConfig(
        host=values["SMARTSTOCK_DB_HOST"],
        port=int(values.get("SMARTSTOCK_DB_PORT", "5432")),
        dbname=values["SMARTSTOCK_DB_NAME"],
        user=values["SMARTSTOCK_DB_USER"],
        password=values["SMARTSTOCK_DB_PASSWORD"],
        connect_timeout=int(values.get("SMARTSTOCK_DB_CONNECT_TIMEOUT", "5")),
    )
    if (app_config.host not in {"127.0.0.1", "localhost", "::1"}
            or app_config.port != 15432
            or app_config.dbname != "smartstock_pipeline"):
        raise RuntimeError("Integration tests require the dedicated loopback Pipeline development database")
    if app_config.dbname.startswith(DATABASE_PREFIX):
        raise RuntimeError("Refusing to use an existing test database as the source target")
    return app_config, values["POSTGRES_ADMIN_PASSWORD"]


def _counts(result: dict[str, object], field: str) -> dict[str, int]:
    values = result[field]
    if not isinstance(values, dict):
        raise AssertionError(f"{field} is not a count mapping")
    return cast(dict[str, int], values)


def _assert_batch(
    directory: Path,
    *,
    baseline: bool,
    acceptance_status: str = "APPROVED",
) -> dict[str, int]:
    manifest = json.loads((directory / "extraction_metadata.json").read_text(encoding="utf-8"))
    acceptance = json.loads((directory / "acceptance.json").read_text(encoding="utf-8"))
    assert manifest["validation_result"] == "PASS"
    assert manifest["acceptance_status"] == acceptance_status
    assert acceptance["acceptance_status"] == acceptance_status
    assert acceptance["pipeline_run_id"] == manifest["pipeline_run_id"]
    assert acceptance["log_ref"] == manifest["log_ref"]
    assert manifest["baseline"] is baseline
    assert stat.S_IMODE(directory.stat().st_mode) == 0o700

    marker_path = directory / "handover_ready.json"
    if acceptance_status == "APPROVED":
        marker = json.loads(marker_path.read_text(encoding="utf-8"))
        assert marker["acceptance_status"] == "APPROVED"
        assert marker["handover_status"] == "APPROVED"
        assert marker["pipeline_run_id"] == manifest["pipeline_run_id"]
    else:
        assert not marker_path.exists()

    counts: dict[str, int] = {}
    required_files = {"deletions.csv", "extraction_metadata.json", "acceptance.json"}
    if acceptance_status == "APPROVED":
        required_files.add("handover_ready.json")
    for table, contract in CONTRACTS.items():
        path = directory / f"{table}.csv"
        required_files.add(path.name)
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        with path.open(encoding="utf-8", newline="") as source:
            reader = csv.reader(source, strict=True)
            assert tuple(next(reader, ())) == contract.headers
            counts[table] = sum(1 for _ in reader)
    assert {item.name for item in directory.iterdir()} == required_files
    assert all(stat.S_IMODE(item.stat().st_mode) == 0o600 for item in directory.iterdir())
    return counts


def main() -> None:
    app_base, admin_password = _load_settings(ENV_FILE)
    raw_storage_paths = os.environ.get("SMARTSTOCK_TEST_STORAGE_PATHS", "")
    storage_check_paths = [Path(item) for item in raw_storage_paths.split(os.pathsep) if item]
    try:
        minimum_free_bytes = int(os.environ.get("SMARTSTOCK_TEST_MIN_FREE_BYTES", "0"))
    except ValueError as exc:
        raise RuntimeError("SMARTSTOCK_TEST_MIN_FREE_BYTES must be a positive integer") from exc
    if not storage_check_paths or minimum_free_bytes <= 0:
        raise RuntimeError(
            "Set SMARTSTOCK_TEST_STORAGE_PATHS and a positive SMARTSTOCK_TEST_MIN_FREE_BYTES "
            "for the disposable PostgreSQL target filesystem"
        )
    database_name = DATABASE_PREFIX + uuid.uuid4().hex[:12]
    app_config = DatabaseConfig(
        app_base.host,
        app_base.port,
        database_name,
        app_base.user,
        app_base.password,
        app_base.connect_timeout,
    )
    admin_config = {
        "host": app_base.host,
        "port": app_base.port,
        "dbname": "postgres",
        "user": "postgres",
        "password": admin_password,
        "connect_timeout": app_base.connect_timeout,
    }

    temp_context = tempfile.TemporaryDirectory(prefix="smartstock-stage1-e2e-", dir="/root/tmp")
    output_root = Path(temp_context.name)
    os.chmod(output_root, 0o700)
    log_dir = output_root / "logs"
    os.environ["SMARTSTOCK_LOG_DIR"] = str(log_dir)
    database_created = False
    try:
        with psycopg.connect(**admin_config, autocommit=True) as admin:
            admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database_name)))
            database_created = True
            admin.execute(
                sql.SQL("GRANT CONNECT, CREATE ON DATABASE {} TO {}").format(
                    sql.Identifier(database_name), sql.Identifier(app_base.user)
                )
            )
        with psycopg.connect(**{**admin_config, "dbname": database_name}, autocommit=True) as admin:
            admin.execute(
                sql.SQL("GRANT USAGE, CREATE ON SCHEMA public TO {}").format(
                    sql.Identifier(app_base.user)
                )
            )
        with connect(app_config) as database:
            database.execute((ROOT / "db" / "schema.sql").read_text(encoding="utf-8"))

        with connect(app_config) as database:
            database.execute(
                "INSERT INTO products_materials VALUES (1,'Synthetic item','Test',10.00,1,'ACTIVE',NULL)"
            )
            database.execute("INSERT INTO inventory VALUES (1,1,5,1,NULL)")
            database.execute("INSERT INTO orders VALUES (1,2,'2026-10-01','OPEN',10.00)")
            database.execute("INSERT INTO order_items VALUES (1,1,1,1,10.00)")
            database.execute(
                "INSERT INTO stock_movements VALUES (1,1,'IN',5,'2026-10-01 09:00:00',NULL)"
            )

        baseline = run_incremental_pipeline(output_root / "batch-baseline", app_config)
        baseline_counts = _assert_batch(output_root / "batch-baseline", baseline=True)
        assert baseline_counts == {table: 1 for table in CONTRACTS}
        assert _counts(baseline, "extracted_counts") == baseline_counts

        unchanged = run_incremental_pipeline(output_root / "batch-unchanged", app_config)
        unchanged_counts = _assert_batch(output_root / "batch-unchanged", baseline=False)
        assert all(count == 0 for count in unchanged_counts.values())
        assert all(count == 0 for count in _counts(unchanged, "deleted_counts").values())

        # Exercise the actual Stage 1 baseline package through Stage 2 and Stage 3.
        stage2_config_path = output_root / "stage2-config.json"
        stage2_config_path.write_text(
            json.dumps({
                "reporting_timezone": "Asia/Manila",
                "source_timezone": "Asia/Manila",
                "order_status_map": {"OPEN": "OPEN"},
                "eligible_sales_statuses": ["OPEN"],
                "movement_type_map": {"IN": "IN"},
            }),
            encoding="utf-8",
        )
        os.chmod(stage2_config_path, 0o600)
        stage2_output = output_root / "stage2-output"
        stage2_result = run_transformation(
            output_root / "batch-baseline", stage2_output, stage2_config_path,
            output_root / "stage2-state", log_dir=output_root / "stage2-logs",
        )
        assert stage2_result["status"] == "APPROVED"
        stage2_manifest = json.loads((stage2_output / "manifest.json").read_text(encoding="utf-8"))
        expected_warehouse_counts = {
            name: entry["record_count"] for name, entry in stage2_manifest["datasets"].items()
        }
        assert set(expected_warehouse_counts) == {dataset.name for dataset in DATASETS}
        with connect(app_config) as database:
            schema_sql = (ROOT / "db" / "warehouse_schema.sql").read_text(encoding="utf-8")
            database.execute(cast(Any, schema_sql), prepare=False)
        stage3_result = load_pipeline(
            stage2_output,
            config=app_config,
            storage_check_paths=storage_check_paths,
            minimum_free_bytes=minimum_free_bytes,
            log_dir=output_root / "stage3-load-logs",
        )
        assert stage3_result["status"] == "SUCCESS"
        assert stage3_result["records_loaded"] == expected_warehouse_counts
        with connect(app_config) as database:
            for dataset in DATASETS:
                actual_count_row = database.execute(
                    sql.SQL("SELECT COUNT(*) FROM warehouse.{}").format(sql.Identifier(dataset.name))
                ).fetchone()
                assert actual_count_row is not None
                assert actual_count_row[0] == expected_warehouse_counts[dataset.name]
            audit_row = database.execute(
                "SELECT status FROM pipeline_audit.load_runs WHERE load_run_id = %s",
                (stage3_result["run_id"],),
            ).fetchone()
            assert audit_row is not None
            assert audit_row[0] == "SUCCESS"
        print("synthetic_actual_stage1_extraction_to_stage3_warehouse_readback=PASS")

        with connect(app_config) as database:
            watermark_before_review = database.execute(
                "SELECT last_successful_run_id FROM pipeline_extraction_watermark WHERE singleton=TRUE"
            ).fetchone()[0]
            database.execute("ALTER TABLE products_materials ADD COLUMN source_note TEXT")
            database.execute("UPDATE order_items SET quantity=2 WHERE order_item_id=1")
        review_batch_result = run_incremental_pipeline(output_root / "batch-manual-review", app_config)
        manual_counts = _assert_batch(
            output_root / "batch-manual-review",
            baseline=False,
            acceptance_status="MANUAL REVIEW",
        )
        assert review_batch_result["acceptance_status"] == "MANUAL REVIEW"
        assert manual_counts["order_items"] == 1
        blocked = False
        try:
            run_incremental_pipeline(output_root / "batch-blocked-pending-review", app_config)
        except IncrementalPipelineError:
            blocked = True
        assert blocked
        assert not (output_root / "batch-blocked-pending-review").exists()
        review_result = review_batch(
            output_root / "batch-manual-review",
            decision="REJECTED",
            reviewer="synthetic-stage1-reviewer",
            note="Synthetic rejection must leave the incremental watermark unchanged.",
            config=app_config,
        )
        assert review_result["acceptance_status"] == "REJECTED"
        assert not (output_root / "batch-manual-review" / "handover_ready.json").exists()
        with connect(app_config) as database:
            watermark_after_rejection = database.execute(
                "SELECT last_successful_run_id FROM pipeline_extraction_watermark WHERE singleton=TRUE"
            ).fetchone()[0]
            pending_count = database.execute(
                "SELECT COUNT(*) FROM pipeline_extraction_pending_run"
            ).fetchone()[0]
            database.execute("ALTER TABLE products_materials DROP COLUMN source_note")
        assert watermark_after_rejection == watermark_before_review
        assert pending_count == 0

        retry_after_rejection = run_incremental_pipeline(
            output_root / "batch-retry-after-rejection", app_config
        )
        retry_counts = _assert_batch(output_root / "batch-retry-after-rejection", baseline=False)
        assert retry_counts["order_items"] == 1
        assert retry_after_rejection["acceptance_status"] == "APPROVED"

        with connect(app_config) as database:
            database.execute("ALTER TABLE products_materials ADD COLUMN source_note TEXT")
            database.execute("UPDATE products_materials SET unit_price=12.00 WHERE product_id=1")
        approved_review = run_incremental_pipeline(output_root / "batch-manual-approved", app_config)
        approved_review_counts = _assert_batch(
            output_root / "batch-manual-approved",
            baseline=False,
            acceptance_status="MANUAL REVIEW",
        )
        assert approved_review_counts["products_materials"] == 1
        approval_result = review_batch(
            output_root / "batch-manual-approved",
            decision="APPROVED",
            reviewer="synthetic-stage1-reviewer",
            note="Synthetic schema warning approved after review.",
            config=app_config,
        )
        assert approval_result["acceptance_status"] == "APPROVED"
        reviewed_manifest = json.loads(
            (output_root / "batch-manual-approved" / "extraction_metadata.json").read_text(encoding="utf-8")
        )
        assert reviewed_manifest["acceptance_status"] == "APPROVED"
        assert (output_root / "batch-manual-approved" / "handover_ready.json").is_file()
        with connect(app_config) as database:
            approved_watermark = database.execute(
                "SELECT last_successful_run_id FROM pipeline_extraction_watermark WHERE singleton=TRUE"
            ).fetchone()[0]
            pending_count = database.execute(
                "SELECT COUNT(*) FROM pipeline_extraction_pending_run"
            ).fetchone()[0]
            database.execute("ALTER TABLE products_materials DROP COLUMN source_note")
        assert approved_watermark == reviewed_manifest["pipeline_run_id"]
        assert pending_count == 0

        with connect(app_config) as database:
            database.execute("UPDATE products_materials SET unit_price=11.00 WHERE product_id=1")
            database.execute("UPDATE inventory SET quantity_on_hand=4 WHERE inventory_id=1")
            database.execute("UPDATE orders SET status='CLOSED' WHERE order_id=1")
            database.execute("DELETE FROM order_items WHERE order_item_id=1")
            database.execute(
                "INSERT INTO stock_movements VALUES (2,1,'OUT',1,'2026-10-02 09:00:00',NULL)"
            )

        changed = run_incremental_pipeline(output_root / "batch-changed", app_config)
        changed_counts = _assert_batch(output_root / "batch-changed", baseline=False)
        assert changed_counts == {
            "products_materials": 1,
            "inventory": 1,
            "orders": 1,
            "order_items": 0,
            "stock_movements": 1,
        }
        assert _counts(changed, "deleted_counts")["order_items"] == 1
        with (output_root / "batch-changed" / "deletions.csv").open(
            encoding="utf-8", newline=""
        ) as source:
            tombstones = list(csv.DictReader(source))
        assert len(tombstones) == 1 and tombstones[0]["table_name"] == "order_items"

        final_unchanged = run_incremental_pipeline(output_root / "batch-final-unchanged", app_config)
        assert all(count == 0 for count in _counts(final_unchanged, "extracted_counts").values())
        assert all(count == 0 for count in _counts(final_unchanged, "deleted_counts").values())
        recoverable_marker = output_root / "batch-final-unchanged" / "handover_ready.json"
        recoverable_marker.unlink()
        run_incremental_pipeline(output_root / "batch-recovery", app_config)
        assert recoverable_marker.is_file()

        with connect(app_config) as database:
            previous_watermark = database.execute(
                "SELECT last_successful_run_id FROM pipeline_extraction_watermark WHERE singleton=TRUE"
            ).fetchone()[0]
            database.execute("DROP TABLE stock_movements")
        failed = False
        try:
            run_incremental_pipeline(output_root / "batch-failed", app_config)
        except Exception:
            failed = True
        assert failed
        assert not (output_root / "batch-failed").exists()
        with connect(app_config) as database:
            current_watermark = database.execute(
                "SELECT last_successful_run_id FROM pipeline_extraction_watermark WHERE singleton=TRUE"
            ).fetchone()[0]
        assert current_watermark == previous_watermark

        with connect(app_config) as database:
            database.execute((ROOT / "db" / "schema.sql").read_text(encoding="utf-8"))
            database.execute(
                "INSERT INTO stock_movements VALUES (1,1,'IN',5,'2026-10-01 09:00:00',NULL)"
            )
        retried = run_incremental_pipeline(output_root / "batch-retry", app_config)
        _assert_batch(output_root / "batch-retry", baseline=False)
        assert retried["acceptance_status"] == "APPROVED"
        assert all(count == 0 for count in _counts(retried, "extracted_counts").values())

        logs = list(log_dir.glob("*.json"))
        assert logs
        log_data = [json.loads(path.read_text(encoding="utf-8")) for path in logs]
        assert any(entry.get("extraction_status") == "SUCCESS" for entry in log_data)
        assert any(entry.get("extraction_status") == "FAILED" for entry in log_data)
        assert all(stat.S_IMODE(path.stat().st_mode) == 0o600 for path in logs)

        print("stage1_synthetic_postgresql_e2e=PASS")
        print("baseline_rows=5; unchanged_delta_rows=0; changed_tables=4; deletion_tombstones=1")
        print("manual_review_blocks_scheduling_and_rejection_retries_changed_rows=PASS")
        print("manual_approval_commits_candidate_snapshot_before_handover=PASS")
        print("failed_schema_no_publish_and_watermark_unchanged=PASS")
        print("retry_after_schema_repair=PASS")
        print("metadata_success_failure_and_marker_recovery=PASS")
        print("csv_contract_headers_and_private_permissions=PASS")
    finally:
        if database_created:
            try:
                with psycopg.connect(**admin_config, autocommit=True) as admin:
                    admin.execute(
                        sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(
                            sql.Identifier(database_name)
                        )
                    )
            except Exception as exc:
                raise RuntimeError("Failed to remove disposable synthetic integration database") from exc
        temp_context.cleanup()


if __name__ == "__main__":
    main()
