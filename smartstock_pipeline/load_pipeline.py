"""Load an approved cumulative Stage 2 snapshot into the PostgreSQL warehouse."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import sys
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from .db import DatabaseConfig, DatabaseConnectionError, connect


class LoadError(ValueError):
    """Raised when a handover is invalid or a warehouse load cannot be accepted."""


@dataclass(frozen=True)
class Dataset:
    name: str
    columns: tuple[str, ...]
    definition: str
    primary_key: tuple[str, ...]
    foreign_keys: tuple[tuple[str, str, str], ...] = ()


DATASETS: tuple[Dataset, ...] = (
    Dataset("dim_product", ("product_id", "product_name", "category", "unit_price", "reorder_level", "product_status", "updated_at"), "product_id INTEGER, product_name TEXT, category TEXT, unit_price NUMERIC(12,2), reorder_level INTEGER, product_status TEXT, updated_at TIMESTAMP", ("product_id",)),
    Dataset("dim_order", ("order_id", "customer_id", "order_date", "order_status", "reported_total_amount"), "order_id INTEGER, customer_id INTEGER, order_date DATE, order_status TEXT, reported_total_amount NUMERIC(12,2)", ("order_id",)),
    Dataset("fact_order_item", ("order_item_id", "order_id", "product_id", "order_date", "order_status", "quantity", "unit_price", "line_amount"), "order_item_id INTEGER, order_id INTEGER, product_id INTEGER, order_date DATE, order_status TEXT, quantity INTEGER, unit_price NUMERIC(12,2), line_amount NUMERIC(12,2)", ("order_item_id",), (("order_id", "dim_order", "order_id"), ("product_id", "dim_product", "product_id"))),
    Dataset("fact_inventory_snapshot", ("inventory_id", "product_id", "quantity_on_hand", "reorder_level", "last_updated", "stock_level"), "inventory_id INTEGER, product_id INTEGER, quantity_on_hand INTEGER, reorder_level INTEGER, last_updated TIMESTAMP, stock_level TEXT", ("inventory_id",), (("product_id", "dim_product", "product_id"),)),
    Dataset("fact_stock_movement", ("movement_id", "product_id", "movement_date", "movement_month", "movement_year", "movement_direction", "quantity", "reference_id"), "movement_id INTEGER, product_id INTEGER, movement_date TIMESTAMP, movement_month CHAR(7), movement_year INTEGER, movement_direction TEXT, quantity INTEGER, reference_id INTEGER", ("movement_id",), (("product_id", "dim_product", "product_id"),)),
    Dataset("agg_monthly_product_demand", ("order_month", "product_id", "quantity_sold", "movement_class"), "order_month CHAR(7), product_id INTEGER, quantity_sold INTEGER, movement_class TEXT", ("order_month", "product_id"), (("product_id", "dim_product", "product_id"),)),
    Dataset("agg_monthly_order_sales", ("order_month", "order_count", "sales_amount"), "order_month CHAR(7), order_count INTEGER, sales_amount NUMERIC(12,2)", ("order_month",)),
    Dataset("agg_monthly_product_movement", ("movement_month", "product_id", "quantity_in", "quantity_out"), "movement_month CHAR(7), product_id INTEGER, quantity_in INTEGER, quantity_out INTEGER", ("movement_month", "product_id"), (("product_id", "dim_product", "product_id"),)),
    Dataset("agg_annual_stock_in", ("movement_year", "product_id", "quantity_in"), "movement_year INTEGER, product_id INTEGER, quantity_in INTEGER", ("movement_year", "product_id"), (("product_id", "dim_product", "product_id"),)),
)
DATASET_BY_NAME = {item.name: item for item in DATASETS}
MANIFEST_NAME = "manifest.json"
ACCEPTANCE_NAME = "acceptance.json"


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _read_json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise LoadError(f"Cannot read valid JSON metadata: {path.name}") from exc
    if not isinstance(value, dict):
        raise LoadError(f"Metadata must be a JSON object: {path.name}")
    return value


def validate_handover(input_dir: Path) -> tuple[dict[str, Any], dict[str, Path], dict[str, int], str]:
    """Validate approved manifest, all nine files, declared schemas/counts/checksums."""
    try:
        root = input_dir.resolve(strict=True)
    except OSError as exc:
        raise LoadError("Input directory does not exist or cannot be accessed") from exc
    if not root.is_dir():
        raise LoadError("Input path must be a directory")
    manifest_path = root / MANIFEST_NAME
    acceptance_path = root / ACCEPTANCE_NAME
    manifest = _read_json(manifest_path)
    acceptance = _read_json(acceptance_path)

    run_id = manifest.get("run_id")
    batch_id = manifest.get("batch_id")
    if not isinstance(run_id, str) or not run_id.strip() or not isinstance(batch_id, str) or not batch_id.strip():
        raise LoadError("Manifest must declare non-empty run_id and batch_id")
    if manifest.get("status") != "SUCCESS" or manifest.get("snapshot_type") != "FULL_CUMULATIVE":
        raise LoadError("Only SUCCESS FULL_CUMULATIVE transformation manifests may be loaded")
    if acceptance.get("decision") != "APPROVED" or acceptance.get("run_id") != run_id or acceptance.get("batch_id") != batch_id:
        raise LoadError("Transformation acceptance must be APPROVED and match manifest run_id and batch_id")
    files = manifest.get("datasets")
    if not isinstance(files, dict) or set(files) != set(DATASET_BY_NAME):
        raise LoadError("Manifest must declare exactly all nine required datasets")

    paths: dict[str, Path] = {}
    counts: dict[str, int] = {}
    for name, spec in DATASET_BY_NAME.items():
        entry = files[name]
        if not isinstance(entry, dict):
            raise LoadError(f"Invalid manifest entry for {name}")
        filename = entry.get("file")
        if not isinstance(filename, str) or Path(filename).name != filename:
            raise LoadError(f"Dataset path must be a file name inside the handover: {name}")
        try:
            path = (root / filename).resolve(strict=True)
        except OSError as exc:
            raise LoadError(f"Dataset file is missing or cannot be accessed: {name}") from exc
        if path.parent != root or not path.is_file():
            raise LoadError(f"Dataset file is missing or outside the handover: {name}")
        if entry.get("columns") != list(spec.columns):
            raise LoadError(f"Manifest column contract mismatch for {name}")
        expected_hash = entry.get("sha256")
        if not isinstance(expected_hash, str) or not re.fullmatch(r"[0-9a-f]{64}", expected_hash) or _sha256(path) != expected_hash:
            raise LoadError(f"Dataset checksum mismatch for {name}")
        expected_count = entry.get("record_count")
        if not isinstance(expected_count, int) or isinstance(expected_count, bool) or expected_count < 0:
            raise LoadError(f"Invalid record_count for {name}")
        try:
            with path.open("r", encoding="utf-8-sig", newline="") as stream:
                reader = csv.reader(stream)
                header = next(reader, None)
                if header != list(spec.columns):
                    raise LoadError(f"CSV header mismatch for {name}")
                count = sum(1 for row in reader if row)
        except (OSError, UnicodeError, csv.Error) as exc:
            raise LoadError(f"Could not read CSV for {name}") from exc
        if count != expected_count:
            raise LoadError(f"CSV record count does not match manifest for {name}")
        paths[name] = path
        counts[name] = count

    manifest_digest = _sha256(manifest_path)
    if acceptance.get("manifest_sha256") not in (None, manifest_digest):
        raise LoadError("Acceptance manifest_sha256 does not match manifest")
    return manifest, paths, counts, manifest_digest


def _assert_target_schema(cursor: psycopg.Cursor[Any]) -> None:
    rows = cursor.execute(
        """SELECT table_schema, table_name FROM information_schema.tables
           WHERE table_schema = 'warehouse' AND table_type = 'BASE TABLE'"""
    ).fetchall()
    existing = {row[1] for row in rows}
    missing = sorted(set(DATASET_BY_NAME) - existing)
    if missing:
        raise LoadError("Warehouse target tables are missing: " + ", ".join(missing))


def _validate_rows(cursor: psycopg.Cursor[Any], run_id: str) -> None:
    for dataset in DATASETS:
        table = sql.Identifier("stage_" + dataset.name)
        pk = sql.SQL(", ").join(sql.Identifier(name) for name in dataset.primary_key)
        duplicate = cursor.execute(
            sql.SQL("SELECT 1 FROM {} GROUP BY {} HAVING COUNT(*) > 1 LIMIT 1").format(table, pk)
        ).fetchone()
        if duplicate:
            raise LoadError(f"Duplicate primary key in {dataset.name}")
        null_predicate = sql.SQL(" OR ").join(sql.SQL("{} IS NULL").format(sql.Identifier(col)) for col in dataset.primary_key)
        if cursor.execute(sql.SQL("SELECT 1 FROM {} WHERE {} LIMIT 1").format(table, null_predicate)).fetchone():
            raise LoadError(f"Null primary key in {dataset.name}")
        for col, parent, parent_col in dataset.foreign_keys:
            missing = cursor.execute(
                sql.SQL("SELECT 1 FROM {} child LEFT JOIN {} parent ON child.{} = parent.{} WHERE child.{} IS NOT NULL AND parent.{} IS NULL LIMIT 1").format(
                    table, sql.Identifier("stage_" + parent), sql.Identifier(col), sql.Identifier(parent_col), sql.Identifier(col), sql.Identifier(parent_col)
                )
            ).fetchone()
            if missing:
                raise LoadError(f"Orphan {col} reference in {dataset.name}")
    if cursor.execute("SELECT 1 FROM stage_fact_order_item WHERE quantity <= 0 OR unit_price < 0 OR line_amount < 0 LIMIT 1").fetchone():
        raise LoadError("Invalid quantity or amount in fact_order_item")
    if cursor.execute("SELECT 1 FROM stage_fact_inventory_snapshot WHERE quantity_on_hand < 0 OR reorder_level < 0 LIMIT 1").fetchone():
        raise LoadError("Invalid quantity in fact_inventory_snapshot")
    if cursor.execute("SELECT 1 FROM stage_fact_stock_movement WHERE quantity <= 0 OR movement_direction NOT IN ('IN', 'OUT') LIMIT 1").fetchone():
        raise LoadError("Invalid movement in fact_stock_movement")
    if cursor.execute("SELECT 1 FROM stage_agg_monthly_product_demand WHERE quantity_sold < 0 LIMIT 1").fetchone():
        raise LoadError("Invalid quantity_sold in agg_monthly_product_demand")
    if cursor.execute("SELECT 1 FROM stage_agg_monthly_order_sales WHERE order_count < 0 OR sales_amount < 0 LIMIT 1").fetchone():
        raise LoadError("Invalid sales aggregate")
    if cursor.execute("SELECT 1 FROM stage_agg_monthly_product_movement WHERE quantity_in < 0 OR quantity_out < 0 LIMIT 1").fetchone():
        raise LoadError("Invalid movement aggregate")
    if cursor.execute("SELECT 1 FROM stage_agg_annual_stock_in WHERE quantity_in < 0 LIMIT 1").fetchone():
        raise LoadError("Invalid annual stock-in aggregate")
    # All transformed columns are compared against exact input CSV values by COPY;
    # manifest digests, row counts, key checks, and FK checks are fail-closed.
    del run_id


def load_pipeline(input_dir: Path, *, config: DatabaseConfig | None = None) -> dict[str, Any]:
    manifest, paths, counts, manifest_digest = validate_handover(input_dir)
    run_id = "LOAD-" + str(uuid.uuid4())
    batch_id = manifest["batch_id"]
    inserted = {name: counts[name] for name in DATASET_BY_NAME}
    connection = connect(config)
    try:
        with connection.transaction():
            with connection.cursor() as cursor:
                _assert_target_schema(cursor)
                cursor.execute("SELECT pg_advisory_xact_lock(hashtext('smartstock_pipeline:warehouse_load'))")
                for dataset in DATASETS:
                    stage_name = "stage_" + dataset.name
                    cursor.execute(sql.SQL("CREATE TEMP TABLE {} ({}) ON COMMIT DROP").format(
                        sql.Identifier(stage_name), sql.SQL(dataset.definition)
                    ))
                # PostgreSQL COPY is explicit about columns and ordering, never \\copy interpolation.
                for dataset in DATASETS:
                    target = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT CSV, HEADER TRUE)").format(
                        sql.Identifier("stage_" + dataset.name),
                        sql.SQL(", ").join(sql.Identifier(col) for col in dataset.columns),
                    )
                    with cursor.copy(target) as copy, paths[dataset.name].open("rb") as source:
                        for chunk in iter(lambda: source.read(1024 * 1024), b""):
                            copy.write(chunk)
                _validate_rows(cursor, run_id)
                # Child tables before dimensions: dimensions are replaced only after dependents.
                for dataset in reversed(DATASETS[2:]):
                    cursor.execute(sql.SQL("DELETE FROM {}.{}").format(sql.Identifier("warehouse"), sql.Identifier(dataset.name)))
                for name in ("dim_product", "dim_order"):
                    cursor.execute(sql.SQL("DELETE FROM {}.{}").format(sql.Identifier("warehouse"), sql.Identifier(name)))
                for dataset in DATASETS:
                    target_cols = sql.SQL(", ").join([*(sql.Identifier(c) for c in dataset.columns), sql.Identifier("batch_id"), sql.Identifier("loaded_at")])
                    select_cols = sql.SQL(", ").join(sql.Identifier(c) for c in dataset.columns)
                    cursor.execute(
                        sql.SQL("INSERT INTO {}.{} ({}) SELECT {}, %s, CURRENT_TIMESTAMP FROM {}").format(
                            sql.Identifier("warehouse"), sql.Identifier(dataset.name), target_cols,
                            select_cols, sql.Identifier("stage_" + dataset.name)
                        ),
                        (batch_id,),
                    )
                    actual = cursor.execute(sql.SQL("SELECT COUNT(*) FROM {}.{}").format(sql.Identifier("warehouse"), sql.Identifier(dataset.name))).fetchone()[0]
                    if actual != counts[dataset.name]:
                        raise LoadError(f"Post-load row count mismatch for {dataset.name}")
                # Compare staged and target business values in both directions, excluding loader metadata.
                for dataset in DATASETS:
                    cols = sql.SQL(", ").join(sql.Identifier(c) for c in dataset.columns)
                    mismatch = cursor.execute(sql.SQL(
                        "SELECT EXISTS ((SELECT {} FROM {} EXCEPT SELECT {} FROM warehouse.{}) UNION ALL (SELECT {} FROM warehouse.{} EXCEPT SELECT {} FROM {}))"
                    ).format(cols, sql.Identifier("stage_" + dataset.name), cols, sql.Identifier(dataset.name), cols, sql.Identifier(dataset.name), cols, sql.Identifier("stage_" + dataset.name))).fetchone()[0]
                    if mismatch:
                        raise LoadError(f"Post-load value reconciliation failed for {dataset.name}")
        return {
            "run_id": run_id,
            "batch_id": batch_id,
            "transformation_run_id": manifest["run_id"],
            "manifest_sha256": manifest_digest,
            "status": "SUCCESS",
            "records_loaded": inserted,
        }
    except Exception:
        # Connection context rolls back. Re-raise without logging input rows or secrets.
        raise
    finally:
        connection.close()


def _load_env_file(path: Path) -> DatabaseConfig:
    """Read only SMARTSTOCK_DB_* settings from an owner-only .env without echoing them."""
    if path.exists():
        info = path.stat()
        if info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise LoadError("Repository .env must be owned by the current user and mode 0600")
        for raw in path.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            if key.startswith("SMARTSTOCK_DB_"):
                os.environ.setdefault(key, value)
    return DatabaseConfig.from_env()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Load an approved cumulative Stage 2 handover into PostgreSQL")
    parser.add_argument("--input-dir", required=True, type=Path, help="Directory containing manifest.json, acceptance.json, and nine CSVs")
    parser.add_argument("--env-file", type=Path, default=Path(".env"), help="Owner-only database settings file (default: .env)")
    args = parser.parse_args(argv)
    try:
        config = _load_env_file(args.env_file)
        result = load_pipeline(args.input_dir, config=config)
        print(json.dumps(result, sort_keys=True))
        return 0
    except (LoadError, DatabaseConnectionError, psycopg.Error, OSError, ValueError) as exc:
        print(f"load failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
