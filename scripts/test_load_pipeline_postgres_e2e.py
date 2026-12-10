"""Synthetic Stage 3 PostgreSQL integration test; creates/drops only a test DB."""
from __future__ import annotations

import csv
import hashlib
import json
import os
import shutil
import sys
import uuid
from datetime import datetime
from pathlib import Path

import psycopg

ROOT = Path(__file__).resolve().parents[1]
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
) -> None:
    path.mkdir(mode=0o700)
    manifest = {
        "schema_version": "1",
        "run_id": f"TRF-{label}",
        "parent_run_id": "RUN-synthetic-parent",
        "batch_id": f"BATCH-{label}",
        "batch_window": "initial_baseline",
        "snapshot_type": "FULL_CUMULATIVE",
        "status": "SUCCESS",
        "datasets": {},
    }
    rows = {
        "dim_product": [[1, f"Synthetic {label}", "Demo", "not-a-price" if invalid_price else "2.50", 3, "active", "2026-01-01 00:00:00"]],
        "dim_order": [[10, 99, "2026-01-02", "SYNTHETIC", "5.00"]],
        "fact_order_item": [[20, 10, 999 if orphan else 1, "2026-01-02", "SYNTHETIC", 2, "2.50", "5.00"]],
        "fact_inventory_snapshot": [],
        "fact_stock_movement": [],
        "agg_monthly_product_demand": [],
        "agg_monthly_order_sales": [],
        "agg_monthly_product_movement": [],
        "agg_annual_stock_in": [],
    }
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
    manifest_path = path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
    (path / "acceptance.json").write_text(json.dumps({
        "decision": "APPROVED",
        "run_id": manifest["run_id"],
        "batch_id": manifest["batch_id"],
        "manifest_sha256": hashlib.sha256(manifest_path.read_bytes()).hexdigest(),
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
        with psycopg.connect(host=admin.host, port=admin.port, dbname=admin.dbname, user=admin.user, password=admin.password, connect_timeout=5, autocommit=True) as conn:
            exists = conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (test_db,)).fetchone()
            if exists:
                raise RuntimeError("Unique disposable database unexpectedly exists; refusing to reuse it")
            conn.execute(psycopg.sql.SQL("CREATE DATABASE {} OWNER {}").format(psycopg.sql.Identifier(test_db), psycopg.sql.Identifier(app_user)))
            created = True
        with psycopg.connect(host=app.host, port=app.port, dbname=app.dbname, user=app.user, password=app.password, connect_timeout=5) as conn:
            conn.execute((ROOT / "db" / "warehouse_schema.sql").read_text(encoding="utf-8"), prepare=False)
        good = scratch / "good"
        bad = scratch / "bad"
        make_handover(good, label="initial")
        result = load_pipeline(good, config=app)
        assert result["status"] == "SUCCESS"
        assert result["records_loaded"]["dim_product"] == 1
        with psycopg.connect(host=app.host, port=app.port, dbname=app.dbname, user=app.user, password=app.password, connect_timeout=5) as conn:
            assert conn.execute("SELECT product_name FROM warehouse.dim_product").fetchone() == ("Synthetic initial",)
            assert conn.execute("SELECT COUNT(*) FROM warehouse.fact_order_item").fetchone() == (1,)
            audit = conn.execute("SELECT status, batch_id FROM pipeline_audit.load_runs WHERE load_run_id = %s", (result["run_id"],)).fetchone()
            assert audit == ("SUCCESS", "BATCH-initial")
            assert conn.execute("SELECT records_inserted, records_loaded FROM pipeline_audit.load_table_log WHERE load_run_id = %s AND table_name = 'dim_product'", (result["run_id"],)).fetchone() == (1, 1)
            assert conn.execute("SELECT manifest_sha256 FROM pipeline_audit.committed_batches WHERE batch_id = 'BATCH-initial'").fetchone()[0] == result["manifest_sha256"]
        duplicate = load_pipeline(good, config=app)
        assert duplicate["status"] == "SKIPPED_DUPLICATE"
        assert duplicate["records_loaded"]["dim_product"] == 0
        with psycopg.connect(host=app.host, port=app.port, dbname=app.dbname, user=app.user, password=app.password, connect_timeout=5) as conn:
            assert conn.execute("SELECT COUNT(*) FROM pipeline_audit.committed_batches WHERE batch_id = 'BATCH-initial'").fetchone() == (1,)
            assert conn.execute("SELECT status FROM pipeline_audit.load_runs WHERE load_run_id = %s", (duplicate["run_id"],)).fetchone() == ("SKIPPED_DUPLICATE",)
        changed = scratch / "changed"
        make_conflicting_handover(good, changed)
        try:
            load_pipeline(changed, config=app)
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
            load_pipeline(bad, config=app)
        except LoadError as exc:
            assert "Staged row validation rejected input records" in str(exc)
        else:
            raise AssertionError("Orphan fact row unexpectedly loaded")
        with psycopg.connect(host=app.host, port=app.port, dbname=app.dbname, user=app.user, password=app.password, connect_timeout=5) as conn:
            assert conn.execute("SELECT product_name FROM warehouse.dim_product").fetchone() == ("Synthetic initial",)
            assert conn.execute("SELECT COUNT(*) FROM warehouse.fact_order_item").fetchone() == (1,)
            failed_run = conn.execute("SELECT status, error_code FROM pipeline_audit.load_runs WHERE batch_id = 'BATCH-invalid' ORDER BY started_at DESC LIMIT 1").fetchone()
            assert failed_run == ("FAILED", "LoadError")
            assert conn.execute("SELECT COUNT(*) FROM pipeline_audit.load_table_log WHERE load_run_id = (SELECT load_run_id FROM pipeline_audit.load_runs WHERE batch_id = 'BATCH-invalid' ORDER BY started_at DESC LIMIT 1) AND status = 'FAILED'").fetchone() == (9,)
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
            load_pipeline(bad_type, config=app)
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
            load_pipeline(duplicate_keys, config=app)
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
