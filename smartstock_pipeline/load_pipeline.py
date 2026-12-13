"""Load an approved cumulative Stage 2 snapshot into the PostgreSQL warehouse."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import shutil
import subprocess
import stat
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, NoReturn, Sequence
from contextlib import contextmanager

import psycopg
from psycopg import sql

from .db import DatabaseConfig, DatabaseConnectionError, connect
from .run_metadata import safe_error_summary


class LoadError(ValueError):
    """Raised when a handover is invalid or a warehouse load cannot be accepted."""

    def __init__(self, message: str, *, storage_check: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.storage_check = storage_check


def _parse_aware_timestamp(value: Any, field: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise LoadError(f"Manifest {field} must be a timezone-aware ISO-8601 timestamp")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise LoadError(f"Manifest {field} must be a timezone-aware ISO-8601 timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise LoadError(f"Manifest {field} must be a timezone-aware ISO-8601 timestamp")
    return parsed.astimezone(timezone.utc)


@dataclass(frozen=True)
class Dataset:
    name: str
    columns: tuple[str, ...]
    definition: str
    primary_key: tuple[str, ...]
    foreign_keys: tuple[tuple[str, str, str], ...] = ()


DATASETS: tuple[Dataset, ...] = (
    Dataset("dim_product", ("product_id", "product_name", "category", "unit_price", "reorder_level", "product_status", "updated_at"), "product_id INTEGER, product_name TEXT, category TEXT, unit_price NUMERIC(12,2), reorder_level INTEGER, product_status TEXT, updated_at TIMESTAMP", ("product_id",)),
    Dataset("dim_order", ("order_id", "customer_id", "order_date", "order_status", "reported_total_amount"), "order_id INTEGER, customer_id INTEGER, order_date DATE, order_status TEXT, reported_total_amount NUMERIC", ("order_id",)),
    Dataset("fact_order_item", ("order_item_id", "order_id", "product_id", "order_date", "order_status", "quantity", "unit_price", "line_amount"), "order_item_id INTEGER, order_id INTEGER, product_id INTEGER, order_date DATE, order_status TEXT, quantity NUMERIC, unit_price NUMERIC(12,2), line_amount NUMERIC(12,2)", ("order_item_id",), (("order_id", "dim_order", "order_id"), ("product_id", "dim_product", "product_id"))),
    Dataset("fact_inventory_snapshot", ("inventory_id", "product_id", "quantity_on_hand", "reorder_level", "last_updated", "stock_level"), "inventory_id INTEGER, product_id INTEGER, quantity_on_hand INTEGER, reorder_level INTEGER, last_updated TIMESTAMP, stock_level TEXT", ("inventory_id",), (("product_id", "dim_product", "product_id"),)),
    Dataset("fact_stock_movement", ("movement_id", "product_id", "movement_date", "movement_month", "movement_year", "movement_direction", "quantity", "reference_id"), "movement_id INTEGER, product_id INTEGER, movement_date TIMESTAMP, movement_month CHAR(7), movement_year INTEGER, movement_direction TEXT, quantity INTEGER, reference_id INTEGER", ("movement_id",), (("product_id", "dim_product", "product_id"),)),
    Dataset("agg_monthly_product_demand", ("order_month", "product_id", "quantity_sold", "movement_class"), "order_month CHAR(7), product_id INTEGER, quantity_sold NUMERIC, movement_class TEXT", ("order_month", "product_id"), (("product_id", "dim_product", "product_id"),)),
    Dataset("agg_monthly_order_sales", ("order_month", "order_count", "sales_amount"), "order_month CHAR(7), order_count INTEGER, sales_amount NUMERIC", ("order_month",)),
    Dataset("agg_monthly_product_movement", ("movement_month", "product_id", "quantity_in", "quantity_out"), "movement_month CHAR(7), product_id INTEGER, quantity_in INTEGER, quantity_out INTEGER", ("movement_month", "product_id"), (("product_id", "dim_product", "product_id"),)),
    Dataset("agg_annual_stock_in", ("movement_year", "product_id", "quantity_in"), "movement_year INTEGER, product_id INTEGER, quantity_in INTEGER", ("movement_year", "product_id"), (("product_id", "dim_product", "product_id"),)),
)
DATASET_BY_NAME = {item.name: item for item in DATASETS}
MANIFEST_NAME = "manifest.json"
ACCEPTANCE_NAME = "acceptance.json"
AUDIT_TABLES = ("load_runs", "load_table_log", "committed_batches")
REQUIRED_COLUMNS = {
    "dim_product": ("product_id", "product_name", "unit_price"),
    "dim_order": ("order_id", "order_date", "order_status"),
    "fact_order_item": ("order_item_id", "order_id", "product_id", "order_date", "order_status", "quantity", "unit_price", "line_amount"),
    "fact_inventory_snapshot": ("inventory_id", "product_id", "quantity_on_hand"),
    "fact_stock_movement": ("movement_id", "product_id", "movement_date", "movement_month", "movement_year", "movement_direction", "quantity"),
    "agg_monthly_product_demand": ("order_month", "product_id", "quantity_sold"),
    "agg_monthly_order_sales": ("order_month", "order_count", "sales_amount"),
    "agg_monthly_product_movement": ("movement_month", "product_id", "quantity_in", "quantity_out"),
    "agg_annual_stock_in": ("movement_year", "product_id", "quantity_in"),
}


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


def _secure_load_log_dir(path: Path) -> Path:
    """Create/verify the caller-selected private Stage 3 log directory."""
    directory = Path(path).expanduser()
    if directory.is_symlink():
        raise LoadError("Load log location must not be a symbolic link")
    if not directory.exists():
        directory.mkdir(mode=0o700, parents=True, exist_ok=False)
    try:
        info = directory.lstat()
    except OSError as exc:
        raise LoadError("Load log location is unavailable") from exc
    if (not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode)
            or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700):
        raise LoadError("Load log directory must be owned by the current user and mode 0700")
    return directory


def _write_load_log(directory: Path, run_id: str, record: dict[str, Any]) -> Path:
    """Atomically write a private, value-free JSON record for one load attempt."""
    path = directory / f"{run_id}.json"
    if path.exists() or path.is_symlink():
        info = path.lstat()
        if (not stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode)
                or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o600):
            raise LoadError("Existing load log is not a private regular file")
    temporary = directory / f".{run_id}.{uuid.uuid4().hex}.tmp"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    descriptor = os.open(temporary, flags, 0o600)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as target:
            json.dump(record, target, ensure_ascii=False, sort_keys=True)
            target.write("\n")
            target.flush()
            os.fsync(target.fileno())
        os.replace(temporary, path)
        os.chmod(path, 0o600)
    except Exception:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
        raise
    return path


def _check_storage_capacity(
    handover_dir: Path,
    storage_check_paths: Sequence[Path] | None,
    minimum_free_bytes: int | None,
    log_dir: Path | None = None,
) -> dict[str, Any]:
    """Require free-space measurements for handover staging and target filesystems."""

    checked: list[dict[str, Any]] = []

    def fail(message: str, failed_filesystem: dict[str, Any] | None = None) -> NoReturn:
        filesystems = [*checked]
        if failed_filesystem is not None:
            filesystems.append(failed_filesystem)
        raise LoadError(
            message,
            storage_check={
                "check_id": "L-PRE-07",
                "severity": "CRITICAL",
                "result": "FAIL",
                "filesystems": filesystems,
            },
        )

    if (isinstance(minimum_free_bytes, bool) or not isinstance(minimum_free_bytes, int)
            or minimum_free_bytes <= 0):
        fail("An operator-approved positive minimum-free-bytes value is required")
    if not storage_check_paths:
        fail("At least one target --storage-check-path is required")

    candidates = [("handover_staging", Path(handover_dir).expanduser())]
    candidates.extend((f"target_storage_{index}", Path(path).expanduser())
                      for index, path in enumerate(storage_check_paths, start=1))
    if log_dir is not None:
        candidates.append(("local_load_logs", Path(log_dir).expanduser()))
    for role, path in candidates:
        try:
            info = path.lstat()
        except OSError as exc:
            fail("Storage check path is unavailable for L-PRE-07", {
                "filesystem_role": role,
                "error_code": type(exc).__name__,
                "result": "FAIL",
            })
        if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
            fail("Storage check path must be a real directory for L-PRE-07", {
                "filesystem_role": role,
                "error_code": "INVALID_PATH",
                "result": "FAIL",
            })
        try:
            usage = shutil.disk_usage(path)
        except OSError as exc:
            fail("Could not measure available storage for L-PRE-07", {
                "filesystem_role": role,
                "error_code": type(exc).__name__,
                "result": "FAIL",
            })
        if usage.free < minimum_free_bytes:
            fail("Available storage is below the operator-approved reserve (L-PRE-07)", {
                "filesystem_role": role,
                "available_bytes": usage.free,
                "required_free_bytes": minimum_free_bytes,
                "result": "FAIL",
            })
        checked.append({
            "filesystem_role": role,
            "available_bytes": usage.free,
            "required_free_bytes": minimum_free_bytes,
            "result": "PASS",
        })
    return {
        "check_id": "L-PRE-07",
        "severity": "CRITICAL",
        "result": "PASS",
        "filesystems": checked,
    }


def _failed_table_counts(
    table_counts: dict[str, Any], context: dict[str, Any] | None,
) -> dict[str, dict[str, int]]:
    """Summarize failed rows without copying source values into the local log."""
    source_counts = context.get("counts", {}) if context else {}
    rows_written = context.get("rows_written", {}) if context else {}
    report = context.get("report", []) if context else []
    rejected_rows: dict[str, set[Any]] = {}
    for entry in report:
        for item in entry.get("rejected_records", []):
            table_name = item.get("table_name")
            row_ref = item.get("source_record_number", item.get("source_line_number"))
            if table_name in table_counts and row_ref is not None:
                rejected_rows.setdefault(table_name, set()).add(row_ref)

    summarized: dict[str, dict[str, int]] = {}
    for table_name, item in table_counts.items():
        received = int(source_counts.get(table_name, item.get("received", 0)))
        rejected = len(rejected_rows.get(table_name, set()))
        rolled_back = int(rows_written.get(table_name, 0))
        summarized[table_name] = {
            "received": received,
            "loaded": 0,
            "rejected": rejected,
            "unprocessed": max(0, received - rejected - rolled_back),
            "rolled_back": rolled_back,
        }
    return summarized


def _safe_error_code(exc: BaseException) -> str:
    """Return a SQLSTATE when available, otherwise the exception class only."""
    current: BaseException | None = exc
    visited: set[int] = set()
    while current is not None and id(current) not in visited:
        visited.add(id(current))
        sqlstate = getattr(current, "sqlstate", None)
        if isinstance(sqlstate, str) and re.fullmatch(r"[0-9A-Z]{5}", sqlstate):
            return sqlstate
        current = current.__cause__ or current.__context__
    return type(exc).__name__


def _affected_tables(context: dict[str, Any] | None) -> list[str]:
    if not context:
        return []
    return sorted({
        item["table_name"]
        for entry in context.get("report", [])
        for item in entry.get("rejected_records", [])
        if item.get("table_name") in DATASET_BY_NAME
    })


@contextmanager
def _transaction(connection):
    """Keep writes behind psycopg's rollback-on-exception transaction context."""
    with connection.transaction():
        yield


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
    _parse_aware_timestamp(manifest.get("source_snapshot_created_at"), "source_snapshot_created_at")
    _parse_aware_timestamp(manifest.get("created_at"), "created_at")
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

    empty_datasets = sorted(name for name, count in counts.items() if count == 0)
    review = manifest.get("empty_dataset_review")
    if (manifest.get("empty_output_datasets_needing_review") != empty_datasets
            or acceptance.get("empty_output_datasets_needing_review") != empty_datasets
            or not isinstance(review, dict)
            or acceptance.get("empty_dataset_review") != review
            or review.get("empty_datasets") != empty_datasets):
        raise LoadError("Empty-dataset review does not match the staged output counts (L-PRE-11)")
    if empty_datasets:
        reviewer = review.get("reviewer")
        note = review.get("review_note")
        if (review.get("status") != "REVIEWED"
                or review.get("acknowledged_empty_datasets") != empty_datasets
                or not isinstance(reviewer, str) or not reviewer.strip() or len(reviewer) > 100
                or not isinstance(note, str) or not note.strip() or len(note) > 500
                or not all(char.isprintable() for char in reviewer + note)):
            raise LoadError("Every zero-row output dataset requires explicit reviewer acknowledgment (L-PRE-11)")
    elif (review.get("status") != "NOT_REQUIRED" or review.get("reviewer") is not None
          or review.get("review_note") is not None):
        raise LoadError("Empty-dataset review metadata is unexpected for a non-empty handover (L-PRE-11)")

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
    for dataset in DATASETS:
        rows = cursor.execute(
            """SELECT column_name, data_type, character_maximum_length,
                      numeric_precision, numeric_scale
               FROM information_schema.columns
               WHERE table_schema = 'warehouse' AND table_name = %s""",
            (dataset.name,),
        ).fetchall()
        actual = {row[0] for row in rows}
        expected = set(dataset.columns) | {"batch_id", "loaded_at"}
        if actual != expected:
            raise LoadError(f"Warehouse column contract mismatch for {dataset.name}")
        actual_by_name = {row[0]: row[1:] for row in rows}
        definitions = {part.split(" ", 1)[0]: part.split(" ", 1)[1]
                       for part in dataset.definition.split(", ")}
        definitions.update({"batch_id": "TEXT", "loaded_at": "TIMESTAMPTZ"})
        for column, definition in definitions.items():
            info = actual_by_name[column]
            if definition == "INTEGER":
                valid = info[0] == "integer"
            elif definition == "TEXT":
                valid = info[0] == "text"
            elif definition == "DATE":
                valid = info[0] == "date"
            elif definition == "TIMESTAMP":
                valid = info[0] == "timestamp without time zone"
            elif definition == "TIMESTAMPTZ":
                valid = info[0] == "timestamp with time zone"
            elif definition == "NUMERIC":
                valid = info[0] == "numeric" and info[2:4] == (None, None)
            elif definition.startswith("NUMERIC("):
                valid = (info[0] == "numeric" and info[2:4] == (12, 2))
            elif definition.startswith("CHAR("):
                valid = info[0] == "character" and info[1] == 7
            else:
                valid = False
            if not valid:
                raise LoadError(f"Warehouse type contract mismatch for {dataset.name}.{column}")


def _assert_audit_schema(cursor: psycopg.Cursor[Any]) -> None:
    rows = cursor.execute(
        """SELECT table_name FROM information_schema.tables
           WHERE table_schema = 'pipeline_audit' AND table_type = 'BASE TABLE'"""
    ).fetchall()
    missing = sorted(set(AUDIT_TABLES) - {row[0] for row in rows})
    if missing:
        raise LoadError("Pipeline audit tables are missing; apply db/warehouse_schema.sql")
    expected_columns = {
        "load_runs": {"code_version"},
        "load_table_log": {"records_rejected", "records_unprocessed", "records_rolled_back"},
        "committed_batches": {"source_snapshot_created_at", "transformation_created_at"},
    }
    for table_name, required in expected_columns.items():
        present = {row[0] for row in cursor.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'pipeline_audit' AND table_name = %s", (table_name,)
        ).fetchall()}
        if not required <= present:
            raise LoadError("Pipeline audit schema is outdated; apply db/warehouse_schema.sql")


def _validate_snapshot_order(cursor: psycopg.Cursor[Any], manifest: dict[str, Any]) -> str:
    incoming = (
        _parse_aware_timestamp(manifest["source_snapshot_created_at"], "source_snapshot_created_at"),
        _parse_aware_timestamp(manifest["created_at"], "created_at"),
    )
    latest = cursor.execute(
        """SELECT source_snapshot_created_at, transformation_created_at
           FROM pipeline_audit.committed_batches
           ORDER BY committed_at DESC, batch_id DESC
           LIMIT 1 FOR UPDATE"""
    ).fetchone()
    if latest is None:
        return "first committed cumulative snapshot"
    if latest[0] is None or latest[1] is None:
        raise LoadError(
            "Out-of-order batch: latest committed snapshot has no timestamp watermark; "
            "refusing to replace warehouse state"
        )
    previous = (latest[0].astimezone(timezone.utc), latest[1].astimezone(timezone.utc))
    if incoming[0] <= previous[0] or incoming[1] <= previous[1]:
        raise LoadError(
            "Out-of-order batch: source snapshot and transformation timestamps do not "
            "advance the latest committed watermark"
        )
    return "source snapshot and transformation timestamps advance latest committed watermark"


def _audit_table_counts(cursor: psycopg.Cursor[Any], run_id: str, counts: dict[str, int], *, status: str) -> None:
    for name, count in counts.items():
        cursor.execute(
            """INSERT INTO pipeline_audit.load_table_log
               (load_run_id, table_name, records_received, records_loaded,
                records_rejected, records_unprocessed, records_rolled_back,
                records_inserted, records_updated, records_deleted, status)
               VALUES (%s, %s, %s, 0, 0, %s, 0, 0, 0, 0, %s)""",
            (run_id, name, count, count, status),
        )


def _code_version() -> str:
    """Return an explicit release identifier or the repository revision."""
    configured = os.environ.get("SMARTSTOCK_PIPELINE_CODE_VERSION", "").strip()
    if configured:
        return configured[:200]
    repository = Path(__file__).resolve().parents[1]
    try:
        revision = subprocess.run(
            ["git", "-C", str(repository), "rev-parse", "--verify", "HEAD"],
            check=True, capture_output=True, text=True, timeout=2,
        ).stdout.strip()
        dirty = subprocess.run(
            ["git", "-C", str(repository), "status", "--porcelain"],
            check=True, capture_output=True, text=True, timeout=2,
        ).stdout.strip()
        return revision + ("-dirty" if dirty else "")
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def _postload_checks(cursor: psycopg.Cursor[Any], counts: dict[str, int]) -> list[dict[str, Any]]:
    """Run critical warehouse checks inside the uncommitted load transaction."""
    checks: list[dict[str, Any]] = []

    def scalar(query: Any) -> Any:
        row = cursor.execute(query).fetchone()
        if row is None:
            raise LoadError("Post-load validation query returned no result")
        return row[0]

    def record(check_id: str, passed: bool, **details: Any) -> None:
        checks.append({
            "check_id": check_id, "severity": "CRITICAL",
            "result": "PASS" if passed else "FAIL", **details,
        })

    reconciliation: dict[str, dict[str, int]] = {}
    for dataset in DATASETS:
        actual = scalar(sql.SQL("SELECT COUNT(*) FROM warehouse.{}").format(sql.Identifier(dataset.name)))
        reconciliation[dataset.name] = {
            "records_received": counts[dataset.name], "records_loaded": actual,
            "records_rejected": 0, "records_unprocessed": 0, "records_rolled_back": 0,
        }
    record("L-POST-01", all(
        row["records_received"] == row["records_loaded"] + row["records_rejected"]
        and row["records_unprocessed"] == 0 and row["records_rolled_back"] == 0
        for row in reconciliation.values()
    ), table_reconciliation=reconciliation)

    duplicate_counts: dict[str, int] = {}
    null_key_counts: dict[str, int] = {}
    for dataset in DATASETS:
        keys = sql.SQL(", ").join(sql.Identifier(key) for key in dataset.primary_key)
        duplicate_counts[dataset.name] = scalar(sql.SQL(
            "SELECT COUNT(*) FROM (SELECT {} FROM warehouse.{} GROUP BY {} HAVING COUNT(*) > 1) d"
        ).format(keys, sql.Identifier(dataset.name), keys))
        predicate = sql.SQL(" OR ").join(sql.SQL("{} IS NULL").format(sql.Identifier(key)) for key in dataset.primary_key)
        null_key_counts[dataset.name] = scalar(sql.SQL(
            "SELECT COUNT(*) FROM warehouse.{} WHERE {}"
        ).format(sql.Identifier(dataset.name), predicate))
    record("L-POST-02", all(value == 0 for value in duplicate_counts.values())
           and all(value == 0 for value in null_key_counts.values()),
           duplicate_primary_key_rows=duplicate_counts, null_primary_key_rows=null_key_counts)

    orphan_counts: dict[str, int] = {}
    for dataset in DATASETS:
        for child_column, parent_table, parent_column in dataset.foreign_keys:
            key = f"{dataset.name}.{child_column}->{parent_table}.{parent_column}"
            orphan_counts[key] = scalar(sql.SQL(
                "SELECT COUNT(*) FROM warehouse.{} child LEFT JOIN warehouse.{} parent "
                "ON child.{} = parent.{} WHERE child.{} IS NOT NULL AND parent.{} IS NULL"
            ).format(sql.Identifier(dataset.name), sql.Identifier(parent_table),
                     sql.Identifier(child_column), sql.Identifier(parent_column),
                     sql.Identifier(child_column), sql.Identifier(parent_column)))
    record("L-POST-03", all(value == 0 for value in orphan_counts.values()), foreign_key_orphans=orphan_counts)

    null_counts: dict[str, int] = {}
    for table_name, columns in REQUIRED_COLUMNS.items():
        predicate = sql.SQL(" OR ").join(sql.SQL("{} IS NULL").format(sql.Identifier(column)) for column in columns)
        null_counts[table_name] = scalar(sql.SQL(
            "SELECT COUNT(*) FROM warehouse.{} WHERE {}"
        ).format(sql.Identifier(table_name), predicate))
    record("L-POST-04", all(value == 0 for value in null_counts.values()), required_value_null_rows=null_counts)

    amount_columns = {
        "dim_order": ("reported_total_amount",),
        "fact_order_item": ("line_amount",),
        "agg_monthly_order_sales": ("sales_amount",),
    }
    amount_totals: dict[str, dict[str, str]] = {}
    amount_match = True
    for table_name, columns in amount_columns.items():
        for column in columns:
            stage_total = scalar(sql.SQL("SELECT COALESCE(SUM({}), 0) FROM {}").format(
                sql.Identifier(column), sql.Identifier("stage_" + table_name)))
            target_total = scalar(sql.SQL("SELECT COALESCE(SUM({}), 0) FROM warehouse.{}").format(
                sql.Identifier(column), sql.Identifier(table_name)))
            key = f"{table_name}.{column}"
            amount_totals[key] = {"staged": str(stage_total), "loaded": str(target_total)}
            amount_match = amount_match and stage_total == target_total
    record("L-POST-05", amount_match, amount_totals=amount_totals)

    quantity_columns = {
        "fact_order_item": ("quantity",),
        "fact_inventory_snapshot": ("quantity_on_hand",),
        "fact_stock_movement": ("quantity",),
        "agg_monthly_product_demand": ("quantity_sold",),
        "agg_monthly_product_movement": ("quantity_in", "quantity_out"),
        "agg_annual_stock_in": ("quantity_in",),
    }
    quantity_totals: dict[str, dict[str, str]] = {}
    quantity_match = True
    for table_name, columns in quantity_columns.items():
        for column in columns:
            stage_total = scalar(sql.SQL("SELECT COALESCE(SUM({}), 0) FROM {}").format(
                sql.Identifier(column), sql.Identifier("stage_" + table_name)))
            target_total = scalar(sql.SQL("SELECT COALESCE(SUM({}), 0) FROM warehouse.{}").format(
                sql.Identifier(column), sql.Identifier(table_name)))
            key = f"{table_name}.{column}"
            quantity_totals[key] = {"staged": str(stage_total), "loaded": str(target_total)}
            quantity_match = quantity_match and stage_total == target_total
    record("L-POST-06", quantity_match, quantity_totals=quantity_totals)
    return checks


def _assert_permissions(cursor: psycopg.Cursor[Any]) -> None:
    for label, query in (
        ("temporary-table", "SELECT has_database_privilege(current_user, current_database(), 'TEMP')"),
        ("warehouse-schema", "SELECT has_schema_privilege(current_user, 'warehouse', 'USAGE')"),
        ("audit-schema", "SELECT has_schema_privilege(current_user, 'pipeline_audit', 'USAGE')"),
    ):
        if not cursor.execute(query).fetchone()[0]:
            raise LoadError(f"Loader lacks required {label} permission")
    for dataset in DATASETS:
        table_name = "warehouse." + dataset.name
        for privilege in ("SELECT", "INSERT", "UPDATE", "DELETE"):
            if not cursor.execute("SELECT has_table_privilege(current_user, %s, %s)",
                                  (table_name, privilege)).fetchone()[0]:
                raise LoadError(f"Loader lacks required warehouse {privilege} permission")
    for table_name, privileges in (
        ("pipeline_audit.load_runs", ("SELECT", "INSERT", "UPDATE")),
        ("pipeline_audit.load_table_log", ("INSERT",)),
        ("pipeline_audit.committed_batches", ("SELECT", "INSERT")),
    ):
        for privilege in privileges:
            if not cursor.execute("SELECT has_table_privilege(current_user, %s, %s)",
                                  (table_name, privilege)).fetchone()[0]:
                raise LoadError(f"Loader lacks required audit {privilege} permission")


def _change_counts(cursor: psycopg.Cursor[Any], dataset: Dataset, incoming: int) -> dict[str, int]:
    target = sql.Identifier("warehouse", dataset.name)
    stage = sql.Identifier("stage_" + dataset.name)
    join = sql.SQL(" AND ").join(
        sql.SQL("target.{} = staged.{}").format(sql.Identifier(key), sql.Identifier(key))
        for key in dataset.primary_key
    )
    matched = cursor.execute(
        sql.SQL("SELECT COUNT(*) FROM {} target JOIN {} staged ON {}").format(target, stage, join)
    ).fetchone()[0]
    previous = cursor.execute(sql.SQL("SELECT COUNT(*) FROM {}").format(target)).fetchone()[0]
    # Every matched key is updated on a committed full snapshot so batch_id and
    # loaded_at identify the latest snapshot that reconciled the row.
    updated = matched
    return {"records_inserted": incoming - matched,
            "records_updated": updated,
            "records_deleted": previous - matched}


def _delete_missing_staged_dataset(cursor: psycopg.Cursor[Any], dataset: Dataset) -> int:
    """Remove only target keys absent from the complete staged snapshot."""
    join = sql.SQL(" AND ").join(
        sql.SQL("target.{} = staged.{}").format(sql.Identifier(key), sql.Identifier(key))
        for key in dataset.primary_key
    )
    cursor.execute(sql.SQL(
        "DELETE FROM warehouse.{} AS target WHERE NOT EXISTS "
        "(SELECT 1 FROM {} AS staged WHERE {})"
    ).format(sql.Identifier(dataset.name), sql.Identifier("stage_" + dataset.name), join))
    return cursor.rowcount


def _update_staged_dataset(cursor: psycopg.Cursor[Any], dataset: Dataset, batch_id: str) -> int:
    """Refresh matched snapshot rows in place, without inserting existing keys."""
    join = sql.SQL(" AND ").join(
        sql.SQL("target.{} = staged.{}").format(sql.Identifier(key), sql.Identifier(key))
        for key in dataset.primary_key
    )
    assignments = [
        sql.SQL("{} = staged.{}").format(sql.Identifier(column), sql.Identifier(column))
        for column in dataset.columns if column not in dataset.primary_key
    ]
    assignments.extend((
        sql.SQL("batch_id = %s"),
        sql.SQL("loaded_at = CURRENT_TIMESTAMP"),
    ))
    cursor.execute(sql.SQL(
        "UPDATE warehouse.{} AS target SET {} FROM {} AS staged WHERE {}"
    ).format(
        sql.Identifier(dataset.name), sql.SQL(", ").join(assignments),
        sql.Identifier("stage_" + dataset.name), join,
    ), (batch_id,))
    return cursor.rowcount


def _insert_staged_dataset(cursor: psycopg.Cursor[Any], dataset: Dataset, batch_id: str) -> int:
    """Insert only staged keys not already present in the target."""
    target_cols = sql.SQL(", ").join(
        [*(sql.Identifier(column) for column in dataset.columns),
         sql.Identifier("batch_id"), sql.Identifier("loaded_at")]
    )
    select_cols = sql.SQL(", ").join(
        sql.SQL("staged.{}").format(sql.Identifier(column)) for column in dataset.columns
    )
    join = sql.SQL(" AND ").join(
        sql.SQL("target.{} = staged.{}").format(sql.Identifier(key), sql.Identifier(key))
        for key in dataset.primary_key
    )
    cursor.execute(
        sql.SQL(
            "INSERT INTO warehouse.{} ({}) SELECT {}, %s, CURRENT_TIMESTAMP "
            "FROM {} AS staged WHERE NOT EXISTS "
            "(SELECT 1 FROM warehouse.{} AS target WHERE {})"
        ).format(
            sql.Identifier(dataset.name), target_cols, select_cols,
            sql.Identifier("stage_" + dataset.name), sql.Identifier(dataset.name), join,
        ),
        (batch_id,),
    )
    return cursor.rowcount


def _row_rejections(
    cursor: psycopg.Cursor[Any], dataset: Dataset, run_id: str, predicate: sql.Composable,
    *, check_id: str, reason_code: str, field: str | None = None,
) -> list[dict[str, Any]]:
    table = sql.Identifier("stage_" + dataset.name)
    keys = sql.SQL(", ").join(sql.Identifier(name) for name in dataset.primary_key)
    rows = cursor.execute(
        sql.SQL("SELECT source_record_number, {} FROM {} WHERE {} ORDER BY source_record_number").format(
            keys, table, predicate
        )
    ).fetchall()
    rejected_at = datetime.now(timezone.utc).isoformat()
    results = []
    for row in rows:
        record_key = {name: value for name, value in zip(dataset.primary_key, row[1:]) if value is not None}
        item = {
            "load_run_id": run_id,
            "table_name": dataset.name,
            "source_file": dataset.name + ".csv",
            "source_record_number": row[0],
            "record_key": record_key,
            "check_id": check_id,
            "reason_code": reason_code,
            "rejected_at": rejected_at,
        }
        if field:
            item["field"] = field
        results.append(item)
    return results


def _duplicate_key_rejections(
    cursor: psycopg.Cursor[Any], dataset: Dataset, run_id: str,
) -> list[dict[str, Any]]:
    table = sql.Identifier("stage_" + dataset.name)
    grouped_keys = sql.SQL(", ").join(sql.Identifier(name) for name in dataset.primary_key)
    target_keys = sql.SQL(", ").join(
        sql.SQL("target.{}").format(sql.Identifier(name)) for name in dataset.primary_key
    )
    same_key = sql.SQL(" AND ").join(
        sql.SQL("target.{} IS NOT DISTINCT FROM duplicate.{}").format(
            sql.Identifier(name), sql.Identifier(name)
        ) for name in dataset.primary_key
    )
    rows = cursor.execute(
        sql.SQL(
            "SELECT target.source_record_number, {}, duplicate.occurrences "
            "FROM {} AS target JOIN (SELECT {}, COUNT(*) AS occurrences FROM {} "
            "GROUP BY {} HAVING COUNT(*) > 1) AS duplicate ON {} "
            "ORDER BY target.source_record_number"
        ).format(target_keys, table, grouped_keys, table, grouped_keys, same_key)
    ).fetchall()
    rejected_at = datetime.now(timezone.utc).isoformat()
    return [
        {
            "load_run_id": run_id,
            "table_name": dataset.name,
            "source_file": dataset.name + ".csv",
            "source_record_number": row[0],
            "record_key": {name: value for name, value in zip(dataset.primary_key, row[1:-1])
                           if value is not None},
            "check_id": "L-PRE-09",
            "reason_code": "DUPLICATE_PRIMARY_KEY",
            "duplicate_occurrences": row[-1],
            "rejected_at": rejected_at,
        }
        for row in rows
    ]


def _copy_error_rejection(
    exc: psycopg.Error, run_id: str, dataset: Dataset, path: Path,
) -> dict[str, Any] | None:
    diagnostic = getattr(exc, "diag", None)
    context = getattr(diagnostic, "context", None) or str(exc)
    match = re.search(r"COPY\s+stage_[A-Za-z0-9_]+,\s*line\s+(\d+)", context, re.IGNORECASE)
    if not match:
        return None
    field_match = re.search(r"\bcolumn\s+([A-Za-z_][A-Za-z_0-9]*)\s*:", context, re.IGNORECASE)
    field = field_match.group(1) if field_match and field_match.group(1) in dataset.columns else None
    sqlstate = getattr(exc, "sqlstate", None) or getattr(diagnostic, "sqlstate", None)
    item: dict[str, Any] = {
        "load_run_id": run_id,
        "table_name": dataset.name,
        "source_file": path.name,
        "source_line_number": int(match.group(1)),
        "check_id": "L-PRE-03",
        "reason_code": "COPY_DATA_ERROR",
        "error_code": sqlstate if isinstance(sqlstate, str) else "COPY_ERROR",
        "rejected_at": datetime.now(timezone.utc).isoformat(),
    }
    if field:
        item["field"] = field
    return item


def _validate_rows(cursor: psycopg.Cursor[Any], run_id: str) -> list[dict[str, Any]]:
    rejections: list[dict[str, Any]] = []
    for dataset in DATASETS:
        rejections.extend(_duplicate_key_rejections(cursor, dataset, run_id))
        null_predicate = sql.SQL(" OR ").join(
            sql.SQL("{} IS NULL").format(sql.Identifier(col)) for col in dataset.primary_key
        )
        rejections.extend(_row_rejections(
            cursor, dataset, run_id, null_predicate, check_id="L-PRE-09", reason_code="NULL_PRIMARY_KEY"
        ))
        required_non_pk = [column for column in REQUIRED_COLUMNS[dataset.name]
                           if column not in dataset.primary_key]
        if required_non_pk:
            required_nulls = sql.SQL(" OR ").join(
                sql.SQL("{} IS NULL").format(sql.Identifier(column)) for column in required_non_pk
            )
            rejections.extend(_row_rejections(
                cursor, dataset, run_id, required_nulls,
                check_id="L-PRE-09", reason_code="REQUIRED_FIELD_NULL",
            ))
        for col, parent, parent_col in dataset.foreign_keys:
            child_table = sql.Identifier("stage_" + dataset.name)
            parent_table = sql.Identifier("stage_" + parent)
            key_columns = sql.SQL(", ").join(
                sql.SQL("child.{}").format(sql.Identifier(name)) for name in dataset.primary_key
            )
            rows = cursor.execute(
                sql.SQL(
                    "SELECT child.source_record_number, {} FROM {} child "
                    "LEFT JOIN {} parent ON child.{} = parent.{} "
                    "WHERE child.{} IS NOT NULL AND parent.{} IS NULL "
                    "ORDER BY child.source_record_number"
                ).format(
                    key_columns, child_table, parent_table, sql.Identifier(col),
                    sql.Identifier(parent_col), sql.Identifier(col), sql.Identifier(parent_col),
                )
            ).fetchall()
            rejected_at = datetime.now(timezone.utc).isoformat()
            rejections.extend({
                "load_run_id": run_id,
                "table_name": dataset.name,
                "source_file": dataset.name + ".csv",
                "source_record_number": row[0],
                "record_key": {name: value for name, value in zip(dataset.primary_key, row[1:])
                               if value is not None},
                "check_id": "L-PRE-10",
                "reason_code": "ORPHAN_FOREIGN_KEY",
                "field": col,
                "rejected_at": rejected_at,
            } for row in rows)

    invalid_rules: dict[str, tuple[tuple[sql.Composable, str, str], ...]] = {
        "fact_order_item": (
            (sql.SQL("quantity <= 0"), "INVALID_QUANTITY", "quantity"),
            (sql.SQL("unit_price < 0"), "INVALID_AMOUNT", "unit_price"),
            (sql.SQL("line_amount < 0"), "INVALID_AMOUNT", "line_amount"),
        ),
        "fact_inventory_snapshot": (
            (sql.SQL("quantity_on_hand < 0"), "INVALID_QUANTITY", "quantity_on_hand"),
            (sql.SQL("reorder_level < 0"), "INVALID_QUANTITY", "reorder_level"),
        ),
        "fact_stock_movement": (
            (sql.SQL("quantity <= 0"), "INVALID_QUANTITY", "quantity"),
            (sql.SQL("movement_direction NOT IN ('IN', 'OUT')"), "INVALID_MOVEMENT_DIRECTION", "movement_direction"),
        ),
        "agg_monthly_product_demand": ((sql.SQL("quantity_sold < 0"), "INVALID_QUANTITY", "quantity_sold"),),
        "agg_monthly_order_sales": (
            (sql.SQL("order_count < 0"), "INVALID_QUANTITY", "order_count"),
            (sql.SQL("sales_amount < 0"), "INVALID_AMOUNT", "sales_amount"),
        ),
        "agg_monthly_product_movement": (
            (sql.SQL("quantity_in < 0"), "INVALID_QUANTITY", "quantity_in"),
            (sql.SQL("quantity_out < 0"), "INVALID_QUANTITY", "quantity_out"),
        ),
        "agg_annual_stock_in": ((sql.SQL("quantity_in < 0"), "INVALID_QUANTITY", "quantity_in"),),
    }
    for dataset_name, rules in invalid_rules.items():
        dataset = DATASET_BY_NAME[dataset_name]
        for predicate, reason_code, field in rules:
            rejections.extend(_row_rejections(
                cursor, dataset, run_id, predicate,
                check_id="L-PRE-09", reason_code=reason_code, field=field,
            ))
    # The source row values remain in the approved handover only. Audit records
    # retain identifiers/locators and reason codes, never rejected cell values.
    return rejections


def _load_pipeline_attempt(
    input_dir: Path,
    *,
    config: DatabaseConfig | None = None,
    run_id: str | None = None,
    storage_report: dict[str, Any] | None = None,
) -> dict[str, Any]:
    manifest, paths, counts, manifest_digest = validate_handover(input_dir)
    run_id = run_id or ("LOAD-" + str(uuid.uuid4()))
    code_version = _code_version()
    batch_id = manifest["batch_id"]
    transformation_run_id = manifest["run_id"]
    started_at = datetime.now(timezone.utc)
    started_clock = time.monotonic()
    connection = connect(config)
    run_registered = False
    empty_datasets = sorted(name for name, count in counts.items() if count == 0)
    report: list[dict[str, Any]] = [storage_report] if storage_report is not None else []
    report.append({
        "check_id": "L-PRE-11", "severity": "CRITICAL", "result": "PASS",
        "empty_datasets": empty_datasets,
        "reviewer": manifest["empty_dataset_review"].get("reviewer"),
    })
    rows_written: dict[str, int] = {}
    try:
        # Persist STARTED independently so the load transaction can roll back
        # without losing the final failure record.
        with _transaction(connection):
            with connection.cursor() as cursor:
                _assert_audit_schema(cursor)
                cursor.execute(
                    """INSERT INTO pipeline_audit.load_runs
                       (load_run_id, batch_id, transformation_run_id, manifest_sha256,
                        code_version, status, started_at)
                       VALUES (%s, %s, %s, %s, %s, 'STARTED', %s)""",
                    (run_id, batch_id, transformation_run_id, manifest_digest, code_version, started_at),
                )
        run_registered = True

        skipped = False
        with _transaction(connection):
            with connection.cursor() as cursor:
                cursor.execute("SELECT pg_advisory_xact_lock(hashtext('smartstock_pipeline:warehouse_load'))")
                _assert_target_schema(cursor)
                _assert_permissions(cursor)
                existing = cursor.execute(
                    "SELECT manifest_sha256 FROM pipeline_audit.committed_batches WHERE batch_id = %s FOR UPDATE",
                    (batch_id,),
                ).fetchone()
                if existing:
                    if existing[0].strip() != manifest_digest:
                        raise LoadError("Batch ID is already committed with a different manifest; use a new correction batch ID")
                    skipped = True
                    report.append({"check_id": "L-PRE-08", "result": "PASS", "detail": "identical committed batch skipped"})
                    cursor.execute(
                        """UPDATE pipeline_audit.load_runs SET status = 'SKIPPED_DUPLICATE',
                           ended_at = %s, duration_ms = %s, validation_report = %s::jsonb
                           WHERE load_run_id = %s""",
                        (datetime.now(timezone.utc), int((time.monotonic() - started_clock) * 1000),
                         json.dumps(report), run_id),
                    )
                    _audit_table_counts(cursor, run_id, counts, status="SKIPPED_DUPLICATE")
                else:
                    try:
                        snapshot_order_detail = _validate_snapshot_order(cursor, manifest)
                    except LoadError:
                        report.append({
                            "check_id": "L-PRE-08",
                            "result": "FAIL",
                            "detail": "snapshot order did not advance the committed watermark",
                        })
                        raise
                    report.extend([
                        {"check_id": "L-PRE-01", "result": "PASS", "detail": "database connection established"},
                        {"check_id": "L-PRE-02", "result": "PASS", "detail": "required warehouse and audit permissions verified"},
                        {"check_id": "L-PRE-03", "result": "PASS", "detail": "warehouse columns and incoming file contracts verified"},
                        {"check_id": "L-PRE-05", "result": "PASS", "detail": "all nine checksummed cumulative datasets verified"},
                        {"check_id": "L-PRE-06", "result": "PASS", "detail": "manifest counts match CSV rows"},
                        {"check_id": "L-PRE-08", "result": "PASS", "detail": snapshot_order_detail},
                    ])
                    for dataset in DATASETS:
                        stage_name = "stage_" + dataset.name
                        cursor.execute(sql.SQL(
                            "CREATE TEMP TABLE {} (source_record_number BIGINT GENERATED ALWAYS AS IDENTITY, {}) ON COMMIT DROP"
                        ).format(
                            sql.Identifier(stage_name), sql.SQL(dataset.definition)
                        ))
                    for dataset in DATASETS:
                        copy_query = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT CSV, HEADER TRUE)").format(
                            sql.Identifier("stage_" + dataset.name),
                            sql.SQL(", ").join(sql.Identifier(col) for col in dataset.columns),
                        )
                        try:
                            with cursor.copy(copy_query) as copy, paths[dataset.name].open("rb") as source:
                                for chunk in iter(lambda: source.read(1024 * 1024), b""):
                                    copy.write(chunk)
                        except psycopg.Error as copy_error:
                            rejection = _copy_error_rejection(
                                copy_error, run_id, dataset, paths[dataset.name]
                            )
                            if rejection:
                                report.append({
                                    "check_id": "L-PRE-03",
                                    "result": "FAIL",
                                    "rejected_record_count": 1,
                                    "rejected_records": [rejection],
                                })
                                raise LoadError("Typed staging COPY rejected an input record") from copy_error
                            raise
                    rejected_records = _validate_rows(cursor, run_id)
                    if rejected_records:
                        affected_rows = {
                            (item["table_name"], item.get("source_record_number"))
                            for item in rejected_records
                        }
                        report.append({
                            "check_id": "L-PRE-09/10",
                            "result": "FAIL",
                            "rejected_record_count": len(affected_rows),
                            "rejected_records": rejected_records,
                        })
                        raise LoadError("Staged row validation rejected input records")
                    report.extend([
                        {"check_id": "L-PRE-09", "result": "PASS", "detail": "staging key and required-value checks passed"},
                        {"check_id": "L-PRE-10", "result": "PASS", "detail": "staging foreign-key checks passed"},
                    ])

                    changes = {dataset.name: _change_counts(cursor, dataset, counts[dataset.name]) for dataset in DATASETS}
                    for dataset in reversed(DATASETS):
                        deleted = _delete_missing_staged_dataset(cursor, dataset)
                        if deleted != changes[dataset.name]["records_deleted"]:
                            raise LoadError(f"Delete count mismatch for {dataset.name}")
                    for dataset in DATASETS:
                        updated = _update_staged_dataset(cursor, dataset, batch_id)
                        inserted = _insert_staged_dataset(cursor, dataset, batch_id)
                        if updated != changes[dataset.name]["records_updated"]:
                            raise LoadError(f"Update count mismatch for {dataset.name}")
                        if inserted != changes[dataset.name]["records_inserted"]:
                            raise LoadError(f"Insert count mismatch for {dataset.name}")
                        rows_written[dataset.name] = updated + inserted
                        if rows_written[dataset.name] != counts[dataset.name]:
                            raise LoadError(f"Snapshot reconciliation count mismatch for {dataset.name}")
                        actual = cursor.execute(sql.SQL("SELECT COUNT(*) FROM warehouse.{}").format(
                            sql.Identifier(dataset.name))).fetchone()[0]
                        if actual != counts[dataset.name]:
                            report.append({"check_id": "L-POST-" + dataset.name, "severity": "CRITICAL",
                                           "result": "FAIL", "records_expected": counts[dataset.name],
                                           "records_actual": actual, "business_values_match": None})
                            raise LoadError(f"Post-load row count mismatch for {dataset.name}")
                        cols = sql.SQL(", ").join(sql.Identifier(c) for c in dataset.columns)
                        mismatch = cursor.execute(sql.SQL(
                            "SELECT EXISTS ((SELECT {} FROM {} EXCEPT SELECT {} FROM warehouse.{}) UNION ALL (SELECT {} FROM warehouse.{} EXCEPT SELECT {} FROM {}))"
                        ).format(cols, sql.Identifier("stage_" + dataset.name), cols, sql.Identifier(dataset.name),
                                 cols, sql.Identifier(dataset.name), cols, sql.Identifier("stage_" + dataset.name))).fetchone()[0]
                        if mismatch:
                            report.append({"check_id": "L-POST-" + dataset.name, "severity": "CRITICAL",
                                           "result": "FAIL", "records_expected": counts[dataset.name],
                                           "records_actual": actual, "business_values_match": False})
                            raise LoadError(f"Post-load value reconciliation failed for {dataset.name}")
                        report.append({"check_id": "L-POST-" + dataset.name, "severity": "CRITICAL", "result": "PASS",
                                       "records_expected": counts[dataset.name], "records_actual": actual,
                                       "business_values_match": True})
                        cursor.execute(
                            """INSERT INTO pipeline_audit.load_table_log
                               (load_run_id, table_name, records_received, records_loaded,
                                records_rejected, records_unprocessed, records_rolled_back,
                                records_inserted, records_updated, records_deleted, status)
                               VALUES (%s,%s,%s,%s,0,0,0,%s,%s,%s,'SUCCESS')""",
                            (run_id, dataset.name, counts[dataset.name], actual,
                             changes[dataset.name]["records_inserted"], changes[dataset.name]["records_updated"],
                             changes[dataset.name]["records_deleted"]),
                        )
                    report.extend(_postload_checks(cursor, counts))
                    cursor.execute(
                        """INSERT INTO pipeline_audit.committed_batches
                           (batch_id, manifest_sha256, transformation_run_id, load_run_id, committed_at,
                            source_snapshot_created_at, transformation_created_at)
                           VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                        (
                            batch_id, manifest_digest, transformation_run_id, run_id,
                            datetime.now(timezone.utc),
                            _parse_aware_timestamp(manifest["source_snapshot_created_at"], "source_snapshot_created_at"),
                            _parse_aware_timestamp(manifest["created_at"], "created_at"),
                        ),
                    )
                    cursor.execute(
                        """UPDATE pipeline_audit.load_runs SET status = 'SUCCESS', ended_at = %s,
                           duration_ms = %s, validation_report = %s::jsonb WHERE load_run_id = %s""",
                        (datetime.now(timezone.utc), int((time.monotonic() - started_clock) * 1000),
                         json.dumps(report), run_id),
                    )
        return {
            "run_id": run_id, "batch_id": batch_id,
            "transformation_run_id": transformation_run_id,
            "manifest_sha256": manifest_digest,
            "code_version": code_version,
            "status": "SKIPPED_DUPLICATE" if skipped else "SUCCESS",
            "records_loaded": {name: 0 if skipped else counts[name] for name in DATASET_BY_NAME},
            "validation_report": report,
        }
    except Exception as exc:
        failure_context = {
            "counts": counts,
            "rows_written": rows_written.copy(),
            "report": report.copy(),
        }
        try:
            setattr(exc, "load_failure_context", failure_context)
        except (AttributeError, TypeError):
            pass
        if run_registered:
            # Do not persist driver exception text: it can contain row values or
            # server details. Error class and a generic reason are sufficient.
            try:
                with _transaction(connection):
                    with connection.cursor() as cursor:
                        cursor.execute(
                            """UPDATE pipeline_audit.load_runs SET status = 'FAILED', ended_at = %s,
                               duration_ms = %s, validation_report = %s::jsonb,
                               error_code = %s, error_message = %s WHERE load_run_id = %s""",
                            (datetime.now(timezone.utc), int((time.monotonic() - started_clock) * 1000),
                             json.dumps(report + [{"check_id": "LOAD", "result": "FAIL"}]),
                             _safe_error_code(exc), "Load did not commit; inspect restricted database diagnostics.", run_id),
                        )
                        rejected_rows: dict[str, set[Any]] = {}
                        for entry in report:
                            for rejected in entry.get("rejected_records", []):
                                table_name = rejected.get("table_name")
                                row_ref = rejected.get("source_record_number", rejected.get("source_line_number"))
                                if table_name in counts and row_ref is not None:
                                    rejected_rows.setdefault(table_name, set()).add(row_ref)
                        for name, received in counts.items():
                            rejected = len(rejected_rows.get(name, set()))
                            rolled_back = rows_written.get(name, 0)
                            unprocessed = max(0, received - rejected - rolled_back)
                            cursor.execute(
                                """INSERT INTO pipeline_audit.load_table_log
                                   (load_run_id, table_name, records_received, records_loaded,
                                    records_rejected, records_unprocessed, records_rolled_back,
                                    records_inserted, records_updated, records_deleted, status)
                                   VALUES (%s,%s,%s,0,%s,%s,%s,0,0,0,'FAILED')""",
                                (run_id, name, received, rejected, unprocessed, rolled_back),
                            )
            except Exception as audit_exc:
                audit_failure = LoadError("Load failed and its audit failure record could not be persisted")
                try:
                    setattr(audit_failure, "load_failure_context", failure_context)
                except (AttributeError, TypeError):
                    pass
                raise audit_failure from audit_exc
        raise
    finally:
        connection.close()


LOAD_RETRY_DELAYS_SECONDS = (300, 600)
RETRYABLE_SQLSTATES = {"40001", "40P01", "55P03"}


def _is_retryable_database_error(exc: Exception) -> bool:
    current: BaseException | None = exc
    visited: set[int] = set()
    while current is not None and id(current) not in visited:
        visited.add(id(current))
        if isinstance(current, (DatabaseConnectionError, psycopg.OperationalError)):
            return True
        sqlstate = getattr(current, "sqlstate", None)
        if isinstance(sqlstate, str) and (sqlstate.startswith("08") or sqlstate in RETRYABLE_SQLSTATES):
            return True
        current = current.__cause__ or current.__context__
    return False


def load_pipeline(
    input_dir: Path,
    *,
    config: DatabaseConfig | None = None,
    storage_check_paths: Sequence[Path] | None = None,
    minimum_free_bytes: int | None = None,
    log_dir: Path | None = None,
) -> dict[str, Any]:
    """Load an approved handover after explicit storage and private-log preflight."""
    if log_dir is None:
        raise LoadError("An explicit owner-only --log-dir is required")
    private_log_dir = _secure_load_log_dir(Path(log_dir))
    target_database = config.dbname if config is not None else os.getenv("SMARTSTOCK_DB_NAME")

    for attempt in range(len(LOAD_RETRY_DELAYS_SECONDS) + 1):
        run_id = "LOAD-" + str(uuid.uuid4())
        started_at = datetime.now(timezone.utc)
        started_clock = time.monotonic()
        record: dict[str, Any] = {
            "run_id": run_id,
            "batch_id": None,
            "transformation_run_id": None,
            "target_database": target_database,
            "target_schema": "warehouse",
            "code_version": _code_version(),
            "status": "STARTED",
            "started_at": started_at.isoformat(),
            "ended_at": None,
            "duration_ms": None,
            "table_counts": {},
            "storage_check": None,
            "validation_results": [],
            "affected_tables": [],
            "error_code": None,
            "error_message": None,
        }
        log_path = _write_load_log(private_log_dir, run_id, record)
        try:
            manifest, _paths, counts, manifest_digest = validate_handover(Path(input_dir))
            record.update({
                "batch_id": manifest["batch_id"],
                "transformation_run_id": manifest["run_id"],
                "manifest_sha256": manifest_digest,
                "table_counts": {
                    name: {
                        "received": count,
                        "loaded": 0,
                        "rejected": 0,
                        "unprocessed": count,
                        "rolled_back": 0,
                    }
                    for name, count in counts.items()
                },
            })
            storage_report = _check_storage_capacity(
                Path(input_dir), storage_check_paths, minimum_free_bytes,
                log_dir=private_log_dir,
            )
            record["storage_check"] = storage_report
            _write_load_log(private_log_dir, run_id, record)
            result = _load_pipeline_attempt(
                Path(input_dir), config=config, run_id=run_id,
                storage_report=storage_report,
            )
        except Exception as exc:
            ended_at = datetime.now(timezone.utc)
            storage_failure = getattr(exc, "storage_check", None)
            if storage_failure is not None:
                record["storage_check"] = storage_failure
            record["table_counts"] = _failed_table_counts(
                record.get("table_counts", {}), getattr(exc, "load_failure_context", None)
            )
            record["affected_tables"] = _affected_tables(
                getattr(exc, "load_failure_context", None)
            )
            record.update({
                "status": "FAILED",
                "ended_at": ended_at.isoformat(),
                "duration_ms": int((time.monotonic() - started_clock) * 1000),
                "error_code": _safe_error_code(exc),
                "error_message": safe_error_summary(exc),
            })
            try:
                _write_load_log(private_log_dir, run_id, record)
            except (OSError, LoadError):
                raise LoadError("Load failed and its restricted local failure log could not be recorded") from exc
            if attempt >= len(LOAD_RETRY_DELAYS_SECONDS) or not _is_retryable_database_error(exc):
                raise
            time.sleep(LOAD_RETRY_DELAYS_SECONDS[attempt])
            continue

        ended_at = datetime.now(timezone.utc)
        record.update({
            "status": result["status"],
            "ended_at": ended_at.isoformat(),
            "duration_ms": int((time.monotonic() - started_clock) * 1000),
            "table_counts": {
                name: {
                    "received": counts[name],
                    "loaded": result.get("records_loaded", {}).get(name, 0),
                    "rejected": 0,
                    "unprocessed": counts[name] - result.get("records_loaded", {}).get(name, 0),
                    "rolled_back": 0,
                }
                for name in counts
            },
            "validation_results": [
                {key: check[key] for key in ("check_id", "severity", "result", "detail") if key in check}
                for check in result.get("validation_report", [])
            ],
        })
        try:
            _write_load_log(private_log_dir, run_id, record)
            result["log_path"] = str(log_path)
        except (OSError, LoadError):
            # The database audit row is committed with the target snapshot and
            # remains authoritative if the local mirror cannot be finalized.
            result["log_warning"] = "Database audit is authoritative; local log finalization failed."
        return result
    raise AssertionError("unreachable retry loop exit")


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
    parser.add_argument("--storage-check-path", action="append", required=True, type=Path,
                        help="Host path for each PostgreSQL data/WAL filesystem; repeat for separate filesystems")
    parser.add_argument("--minimum-free-bytes", required=True, type=int,
                        help="Operator-approved minimum free bytes required on every checked filesystem")
    parser.add_argument("--log-dir", required=True, type=Path,
                        help="Explicit owner-only directory for per-attempt JSON load logs")
    args = parser.parse_args(argv)
    try:
        config = _load_env_file(args.env_file)
        result = load_pipeline(
            args.input_dir,
            config=config,
            storage_check_paths=args.storage_check_path,
            minimum_free_bytes=args.minimum_free_bytes,
            log_dir=args.log_dir,
        )
        print(json.dumps(result, sort_keys=True))
        return 0
    except (LoadError, DatabaseConnectionError, psycopg.Error, OSError, ValueError) as exc:
        print(f"load failed: {safe_error_summary(exc)}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
