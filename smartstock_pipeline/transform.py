"""Stage 2 transformation of acceptance-gated Stage 1 CSV packages.

Client data is read only from the handover files. The Stage 1 database is never
queried or modified. Business-specific code maps and thresholds are mandatory
configuration rather than guessed defaults.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import shutil
import stat
import sys
import tempfile
import uuid
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from smartstock_pipeline.acceptance import verify_success_log
from smartstock_pipeline.validate_contract import CONTRACTS, _valid_field_value, validate_csv

INPUT_FILES = {name: f"{name}.csv" for name in CONTRACTS}
PK = {name: CONTRACTS[name].primary_key[0] for name in CONTRACTS}
OUTPUT_HEADERS = {
    "dim_product": ("product_id", "product_name", "category", "unit_price", "reorder_level", "product_status", "updated_at"),
    "dim_order": ("order_id", "customer_id", "order_date", "order_status", "reported_total_amount"),
    "fact_order_item": ("order_item_id", "order_id", "product_id", "order_date", "order_status", "quantity", "unit_price", "line_amount"),
    "fact_inventory_snapshot": ("inventory_id", "product_id", "quantity_on_hand", "reorder_level", "last_updated", "stock_level"),
    "fact_stock_movement": ("movement_id", "product_id", "movement_date", "movement_month", "movement_year", "movement_direction", "quantity", "reference_id"),
    "agg_monthly_product_demand": ("order_month", "product_id", "quantity_sold", "movement_class"),
    "agg_monthly_order_sales": ("order_month", "order_count", "sales_amount"),
    "agg_monthly_product_movement": ("movement_month", "product_id", "quantity_in", "quantity_out"),
    "agg_annual_stock_in": ("movement_year", "product_id", "quantity_in"),
}
OUTPUT_KEY_FIELDS = {
    "agg_monthly_product_demand": ("order_month", "product_id"),
    "agg_monthly_product_movement": ("movement_month", "product_id"),
    "agg_annual_stock_in": ("movement_year", "product_id"),
}
RULE_VERSION = "stage2-v5"
DEFAULT_FAST_MOVING_MIN_MONTHLY_QUANTITY = 10
DEFAULT_REJECTION_THRESHOLD = 0.01

class TransformationError(ValueError):
    """Input, configuration, or validation prevents a safe transformation."""


def _json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise TransformationError(f"Required JSON is unreadable: {path.name}") from exc
    if not isinstance(value, dict):
        raise TransformationError(f"Required JSON must be an object: {path.name}")
    return value


def _normalize_aware_timestamp(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise TransformationError(f"{field} must be a timezone-aware ISO-8601 timestamp")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise TransformationError(f"{field} must be a timezone-aware ISO-8601 timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise TransformationError(f"{field} must be a timezone-aware ISO-8601 timestamp")
    return parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _secure_file(path: Path, *, mode: int = 0o600) -> None:
    try:
        info = path.lstat()
    except OSError as exc:
        raise TransformationError("Required package file is missing") from exc
    if (not stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode)
            or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != mode):
        raise TransformationError("Package files must be regular owner-only mode-0600 files")


def _secure_dir(path: Path, *, allow_create: bool = False) -> Path:
    if allow_create and not path.exists() and not path.is_symlink():
        path.mkdir(parents=True, mode=0o700, exist_ok=False)
    try:
        info = path.lstat()
    except OSError as exc:
        raise TransformationError("Required directory is missing") from exc
    if (not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode)
            or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700):
        raise TransformationError("Directories must be real owner-only mode-0700 directories")
    return path


def _load_config(path: str | Path) -> dict[str, Any]:
    config = _json(Path(path).expanduser())
    _secure_file(Path(path).expanduser())
    required = {"reporting_timezone", "source_timezone", "order_status_map",
                "eligible_sales_statuses", "movement_type_map"}
    missing = sorted(required - set(config))
    if missing:
        raise TransformationError("Configuration is missing required keys: " + ", ".join(missing))
    try:
        ZoneInfo(config["reporting_timezone"])
        ZoneInfo(config["source_timezone"])
    except (ZoneInfoNotFoundError, TypeError) as exc:
        raise TransformationError("Configured time zones must be valid IANA names") from exc
    if not isinstance(config["order_status_map"], dict) or not config["order_status_map"]:
        raise TransformationError("order_status_map must explicitly map source status codes")
    eligible = config["eligible_sales_statuses"]
    if not isinstance(eligible, list) or not eligible:
        raise TransformationError("eligible_sales_statuses must explicitly list qualifying statuses")
    mapped = set(config["order_status_map"].values())
    if not set(eligible) <= mapped:
        raise TransformationError("Eligible sales statuses must be values in order_status_map")
    if not isinstance(config["movement_type_map"], dict):
        raise TransformationError("movement_type_map must be an object")
    if any(direction not in {"IN", "OUT"} for direction in config["movement_type_map"].values()):
        raise TransformationError("movement_type_map values must be IN or OUT")
    config.setdefault("rejection_threshold", DEFAULT_REJECTION_THRESHOLD)
    threshold = config["rejection_threshold"]
    if isinstance(threshold, bool) or not isinstance(threshold, (int, float)) or not 0 <= threshold <= 1:
        raise TransformationError("rejection_threshold must be a fraction from 0 to 1")
    config.setdefault("fast_moving_min_monthly_quantity", DEFAULT_FAST_MOVING_MIN_MONTHLY_QUANTITY)
    fast = config["fast_moving_min_monthly_quantity"]
    if isinstance(fast, bool) or not isinstance(fast, int) or fast < 1:
        raise TransformationError("fast_moving_min_monthly_quantity must be a positive integer")
    return config


def _verify_handover(input_dir: Path) -> tuple[dict[str, Any], str]:
    _secure_dir(input_dir)
    manifest_path, acceptance_path, marker_path = (input_dir / x for x in
        ("extraction_metadata.json", "acceptance.json", "handover_ready.json"))
    for path in (manifest_path, acceptance_path, marker_path):
        _secure_file(path)
    manifest, acceptance, marker = map(_json, (manifest_path, acceptance_path, marker_path))
    run_id = manifest.get("pipeline_run_id")
    if (not isinstance(run_id, str) or not run_id
            or manifest.get("validation_result") != "PASS"
            or manifest.get("acceptance_status") != "APPROVED"
            or acceptance.get("pipeline_run_id") != run_id
            or acceptance.get("acceptance_status") != "APPROVED"
            or marker.get("pipeline_run_id") != run_id
            or marker.get("acceptance_status") != "APPROVED"
            or marker.get("handover_status") != "APPROVED"):
        raise TransformationError("Stage 1 manifest, acceptance, and ready marker must match and be APPROVED")
    manifest["source_snapshot_created_at"] = _normalize_aware_timestamp(
        manifest.get("created_at"), "Stage 1 created_at"
    )
    if not isinstance(manifest.get("extraction_window"), str) or not manifest["extraction_window"]:
        raise TransformationError("Stage 1 extraction_window is missing")
    verify_success_log(manifest.get("log_ref"), run_id)
    for table, filename in INPUT_FILES.items():
        path = input_dir / filename
        _secure_file(path)
        count, errors = validate_csv(path, table)
        if errors:
            raise TransformationError(f"Stage 1 CSV contract failed for {table} ({len(errors)} issue(s))")
        expected = manifest.get("extracted_row_counts", {}).get(table)
        if expected is not None and expected != count:
            raise TransformationError(f"Stage 1 manifest row count mismatch for {table}")
    window = manifest["extraction_window"]
    if window != "full_snapshot" and not (window == "initial_baseline" or window.startswith("content_changes_since:")):
        raise TransformationError("Unsupported Stage 1 extraction_window")
    if window != "full_snapshot":
        deletions = input_dir / "deletions.csv"
        _secure_file(deletions)
    elif (input_dir / "deletions.csv").exists() or (input_dir / "deletions.csv").is_symlink():
        raise TransformationError("full_snapshot packages must not include deletion tombstones")
    return manifest, window


def _read_rows(path: Path, table: str) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source, strict=True)
        if tuple(reader.fieldnames or ()) != CONTRACTS[table].headers:
            raise TransformationError(f"CSV header mismatch for {table}")
        return [dict(row) for row in reader]


def _key(table: str, row: Mapping[str, str]) -> str:
    return row[PK[table]]


def _apply_package(input_dir: Path, window: str, state: dict[str, dict[str, dict[str, str]]]) -> tuple[dict[str, dict[str, dict[str, str]]], dict[str, int], dict[str, dict[str, str]], dict[str, int]]:
    incoming = {table: _read_rows(input_dir / filename, table) for table, filename in INPUT_FILES.items()}
    counts = {table: len(rows) for table, rows in incoming.items()}
    candidate = {table: dict(rows) for table, rows in state.items()}
    changes: dict[str, dict[str, str]] = {table: {} for table in CONTRACTS}
    deletion_counts = {table: 0 for table in CONTRACTS}
    if window == "full_snapshot" or window == "initial_baseline":
        candidate = {table: {} for table in CONTRACTS}
    for table, rows in incoming.items():
        seen: set[str] = set()
        for row in rows:
            key = _key(table, row)
            if key in seen:
                raise TransformationError(f"Duplicate primary key in Stage 1 input: {table}")
            seen.add(key)
            previous = candidate[table].get(key)
            changes[table][key] = "unchanged_replay" if previous == row else "update" if previous is not None else "insert"
            candidate[table][key] = row
    if window != "full_snapshot":
        try:
            with (input_dir / "deletions.csv").open(encoding="utf-8-sig", newline="") as source:
                reader = csv.DictReader(source, strict=True)
                if tuple(reader.fieldnames or ()) != ("table_name", "record_id"):
                    raise TransformationError("Invalid deletion tombstone header")
                seen_deletions: set[tuple[str, str]] = set()
                for row in reader:
                    table, record_id = row.get("table_name"), row.get("record_id")
                    if table not in CONTRACTS or not record_id or (table, record_id) in seen_deletions:
                        raise TransformationError("Invalid or duplicate deletion tombstone row")
                    seen_deletions.add((table, record_id))
                    if record_id in changes[table]:
                        raise TransformationError("A package cannot update and delete the same source record")
                    if candidate[table].pop(record_id, None) is not None:
                        deletion_counts[table] += 1
        except (OSError, csv.Error, UnicodeError) as exc:
            raise TransformationError("Deletion tombstones are unreadable") from exc
    return candidate, counts, changes, deletion_counts


def _dec(value: str | None, *, nullable: bool = False) -> Decimal | None:
    if value in (None, ""):
        if nullable:
            return None
        raise InvalidOperation
    result = Decimal(value)
    if not result.is_finite():
        raise InvalidOperation
    return result


def _integer(value: str | None, *, nullable: bool = False) -> int | None:
    number = _dec(value, nullable=nullable)
    if number is None:
        return None
    if number != number.to_integral_value():
        raise InvalidOperation
    return int(number)


def _timestamp(value: str | None, source_zone: ZoneInfo, report_zone: ZoneInfo) -> datetime | None:
    if value in (None, ""):
        return None
    result = datetime.fromisoformat(value)
    if result.tzinfo is None:
        result = result.replace(tzinfo=source_zone)
    return result.astimezone(report_zone)


def _result() -> dict[str, list[dict[str, Any]]]:
    return {name: [] for name in OUTPUT_HEADERS}


def _transform(state: dict[str, dict[str, dict[str, str]]], config: dict[str, Any], *,
               tracked_records: Mapping[str, set[str]] | None = None) -> tuple[dict[str, list[dict[str, Any]]], dict[str, Any], list[dict[str, Any]]]:
    outputs = _result()
    stats: dict[str, Any] = {
        "records_read": {table: len(rows) for table, rows in state.items()},
        "records_accepted": Counter(), "records_rejected": Counter(),
        "records_modified": Counter(), "records_duplicates_removed": Counter(),
        "records_excluded": Counter(), "rules_applied": Counter(), "exclusion_audit": [],
        "canonical_order_statuses": set(config["order_status_map"].values()),
        "eligible_sales_statuses": set(config["eligible_sales_statuses"]),
    }
    quarantine: list[dict[str, Any]] = []
    modified_record_ids: dict[str, set[str]] = {table: set() for table in state}
    product_rows: dict[str, dict[str, Any]] = {}
    order_rows: dict[str, dict[str, Any]] = {}
    report_zone, source_zone = ZoneInfo(config["reporting_timezone"]), ZoneInfo(config["source_timezone"])

    def should_track(table: str, row_id: str) -> bool:
        return tracked_records is None or row_id in tracked_records.get(table, set())

    def reject(table: str, row_id: str, rule: str, reason: str) -> None:
        quarantine.append({"table_name": table, "source_record_id": row_id, "rule_id": rule, "rejection_reason": reason})
        stats["records_rejected"][table] += 1
        if should_track(table, row_id):
            stats["rules_applied"][rule] += 1

    def exclude(table: str, row_id: str, metric: str, rule: str, reason: str) -> None:
        stats["records_excluded"][metric] += 1
        stats["exclusion_audit"].append({"table_name": table, "source_record_id": row_id,
                                          "rule_id": rule, "reason": reason})

    def text(row: Mapping[str, str], field: str, table: str, row_id: str) -> str:
        raw = row.get(field, "") or ""
        cleaned = raw.strip()
        if cleaned != raw:
            if should_track(table, row_id):
                modified_record_ids[table].add(row_id)
                stats["rules_applied"]["C-01"] += 1
        if any(ord(c) < 32 and c not in "\t\n\r" for c in cleaned):
            cleaned = "".join(c for c in cleaned if ord(c) >= 32 or c in "\t\n\r")
            if should_track(table, row_id):
                modified_record_ids[table].add(row_id)
                stats["rules_applied"]["C-11"] += 1
        return cleaned

    for row_id, row in state["products_materials"].items():
        name = text(row, "product_name", "products_materials", row_id)
        category = text(row, "category", "products_materials", row_id) or None
        try:
            price = _dec(row.get("unit_price"))
            reorder = _integer(row.get("reorder_level"), nullable=True)
            updated = _timestamp(row.get("updated_at"), source_zone, report_zone)
        except (InvalidOperation, ValueError, OverflowError):
            reject("products_materials", row_id, "C-03", "invalid numeric or timestamp value")
            continue
        if not name:
            reject("products_materials", row_id, "C-02", "required product name is blank")
            continue
        if price is None or price < 0 or (reorder is not None and reorder < 0):
            reject("products_materials", row_id, "C-03", "negative or missing price/reorder level")
            continue
        product = {"product_id": int(row_id), "product_name": name, "category": category,
                   "unit_price": price, "reorder_level": reorder, "product_status": text(row, "status", "products_materials", row_id),
                   "updated_at": updated.isoformat(sep=" ") if updated else None}
        product_rows[row_id] = product
        outputs["dim_product"].append(product)
        stats["records_accepted"]["products_materials"] += 1

    status_map = config["order_status_map"]
    eligible = set(config["eligible_sales_statuses"])
    for row_id, row in state["orders"].items():
        status = text(row, "status", "orders", row_id)
        try:
            order_date = date.fromisoformat(row.get("order_date", ""))
            amount = _dec(row.get("total_amount"), nullable=True)
            customer_id = _integer(row.get("customer_id"), nullable=True)
        except (InvalidOperation, ValueError):
            reject("orders", row_id, "S-01", "invalid order date or numeric value")
            continue
        canonical = status_map.get(status)
        if not status or canonical is None:
            reject("orders", row_id, "C-07", "missing or unmapped source order status")
            continue
        if amount is not None and amount < 0:
            reject("orders", row_id, "C-12", "negative recorded order total")
            continue
        order = {"order_id": int(row_id), "customer_id": customer_id, "order_date": order_date.isoformat(),
                 "order_status": canonical, "reported_total_amount": amount}
        order_rows[row_id] = order
        outputs["dim_order"].append(order)
        stats["records_accepted"]["orders"] += 1
        if canonical not in eligible:
            exclude("orders", row_id, f"orders_status:{canonical}", "B-05/B-06", "status is not configured as eligible for sales and demand metrics")

    demand: dict[tuple[str, str], Decimal] = defaultdict(Decimal)
    demand_source_rows: Counter[tuple[str, str]] = Counter()
    monthly_sales: dict[str, dict[str, Any]] = {}
    for row_id, order in order_rows.items():
        if order["order_status"] in eligible and order["reported_total_amount"] is not None:
            month = order["order_date"][:7]
            bucket = monthly_sales.setdefault(month, {"order_month": month, "order_count": 0, "sales_amount": Decimal("0")})
            bucket["order_count"] += 1
            bucket["sales_amount"] += order["reported_total_amount"]
        elif order["order_status"] in eligible:
            exclude("orders", row_id, "orders_missing_total_amount", "B-06", "eligible order has no recorded total; omitted from sales amount")

    for row_id, row in state["order_items"].items():
        order_id, product_id = row.get("order_id", ""), row.get("product_id", "")
        if order_id not in order_rows or product_id not in product_rows:
            reject("order_items", row_id, "C-06", "missing accepted order or product reference")
            continue
        try:
            quantity = _dec(row.get("quantity"))
        except InvalidOperation:
            reject("order_items", row_id, "C-08", "quantity must be finite numeric")
            continue
        if quantity is None or quantity <= 0:
            reject("order_items", row_id, "C-08", "quantity must be positive")
            continue
        try:
            price = _dec(row.get("unit_price"))
        except InvalidOperation:
            reject("order_items", row_id, "C-09", "unit price must be finite numeric")
            continue
        if price is None or price < 0:
            reject("order_items", row_id, "C-09", "unit price must be nonnegative")
            continue
        line = (quantity * price).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        order = order_rows[order_id]
        fact = {"order_item_id": int(row_id), "order_id": int(order_id), "product_id": int(product_id),
                "order_date": order["order_date"], "order_status": order["order_status"], "quantity": quantity,
                "unit_price": price.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP), "line_amount": line}
        outputs["fact_order_item"].append(fact)
        stats["records_accepted"]["order_items"] += 1
        if order["order_status"] in eligible:
            key = (order["order_date"][:7], product_id)
            demand[key] += quantity
            demand_source_rows[key] += 1
        else:
            exclude("order_items", row_id, f"order_items_status:{order['order_status']}", "B-05", "order status is not configured as eligible demand")

    for row_id, row in state["inventory"].items():
        product_id = row.get("product_id", "")
        if product_id not in product_rows:
            reject("inventory", row_id, "C-06", "missing accepted product reference")
            continue
        try:
            quantity = _integer(row.get("quantity_on_hand"))
            reorder = _integer(row.get("reorder_level"), nullable=True)
            updated = _timestamp(row.get("last_updated"), source_zone, report_zone)
        except (InvalidOperation, ValueError, OverflowError):
            reject("inventory", row_id, "S-01/S-02", "invalid quantity or timestamp")
            continue
        if quantity is None or quantity < 0 or (reorder is not None and reorder < 0):
            reject("inventory", row_id, "C-05", "inventory quantity/reorder level must be nonnegative")
            continue
        level = "OUT_OF_STOCK" if quantity == 0 else "UNCLASSIFIED" if reorder is None else "LOW_STOCK" if quantity <= reorder else "IN_STOCK"
        outputs["fact_inventory_snapshot"].append({"inventory_id": int(row_id), "product_id": int(product_id),
            "quantity_on_hand": quantity, "reorder_level": reorder,
            "last_updated": updated.isoformat(sep=" ") if updated else None, "stock_level": level})
        stats["records_accepted"]["inventory"] += 1

    movement_map = config["movement_type_map"]
    movement_groups: dict[tuple[str, str], dict[str, int]] = defaultdict(lambda: {"IN": 0, "OUT": 0})
    annual_in: Counter[tuple[int, str]] = Counter()
    for row_id, row in state["stock_movements"].items():
        product_id = row.get("product_id", "")
        if product_id not in product_rows:
            reject("stock_movements", row_id, "C-06", "missing accepted product reference")
            continue
        movement_type = text(row, "movement_type", "stock_movements", row_id)
        direction = movement_map.get(movement_type)
        try:
            quantity = _integer(row.get("quantity"))
            moved_at = _timestamp(row.get("movement_date"), source_zone, report_zone)
            reference = _integer(row.get("reference_id"), nullable=True)
        except (InvalidOperation, ValueError, OverflowError):
            reject("stock_movements", row_id, "S-01/S-02", "invalid movement quantity/date")
            continue
        if direction is None:
            reject("stock_movements", row_id, "S-05", "unmapped stock movement type")
            continue
        if quantity is None or quantity == 0:
            reject("stock_movements", row_id, "C-10", "movement quantity must be nonzero")
            continue
        if quantity < 0:
            reject("stock_movements", row_id, "C-10", "negative movement sign convention is not configured")
            continue
        if moved_at is None:
            reject("stock_movements", row_id, "S-01", "movement date is missing")
            continue
        month, year = moved_at.strftime("%Y-%m"), moved_at.year
        outputs["fact_stock_movement"].append({"movement_id": int(row_id), "product_id": int(product_id),
            "movement_date": moved_at.isoformat(sep=" "), "movement_month": month, "movement_year": year,
            "movement_direction": direction, "quantity": quantity, "reference_id": reference})
        movement_groups[(month, product_id)][direction] += quantity
        if direction == "IN":
            annual_in[(year, product_id)] += quantity
        stats["records_accepted"]["stock_movements"] += 1

    fast_threshold = config.get("fast_moving_min_monthly_quantity", DEFAULT_FAST_MOVING_MIN_MONTHLY_QUANTITY)
    for (month, product_id), quantity in sorted(demand.items()):
        classification = "FAST_MOVING" if quantity >= fast_threshold else "SLOW_MOVING"
        outputs["agg_monthly_product_demand"].append({"order_month": month, "product_id": int(product_id),
            "quantity_sold": quantity, "movement_class": classification})
    outputs["agg_monthly_order_sales"] = [row for _month, row in sorted(monthly_sales.items())]
    outputs["agg_monthly_product_movement"] = [
        {"movement_month": month, "product_id": int(product_id), "quantity_in": vals["IN"], "quantity_out": vals["OUT"]}
        for (month, product_id), vals in sorted(movement_groups.items())]
    outputs["agg_annual_stock_in"] = [
        {"movement_year": year, "product_id": int(product_id), "quantity_in": quantity}
        for (year, product_id), quantity in sorted(annual_in.items())]

    stats["records_modified"] = {table: len(record_ids) for table, record_ids in modified_record_ids.items()}
    for table in CONTRACTS:
        # Input records removed by a duplicate exact-replay are counted separately;
        # conflicting duplicate resolution is intentionally never based on file order.
        stats["records_duplicates_removed"][table] = 0
    stats = {key: dict(value) if isinstance(value, Counter) else value for key, value in stats.items()}
    return outputs, stats, quarantine


def _profile(state: Mapping[str, Mapping[str, Mapping[str, str]]], config: Mapping[str, Any],
             reference_state: Mapping[str, Mapping[str, Mapping[str, str]]] | None = None) -> dict[str, Any]:
    """Create value-free batch metrics/findings, resolving links against approved state."""
    rows_by_table = {table: list(state[table].values()) for table in CONTRACTS}
    report: dict[str, Any] = {
        "tables": {},
        "findings": [],
        "empty_tables_needing_review": sorted(table for table, rows in rows_by_table.items() if not rows),
    }
    for table, contract in CONTRACTS.items():
        records = rows_by_table[table]
        fields: dict[str, Any] = {}
        for field in contract.fields:
            values = [row.get(field.name, "") or "" for row in records]
            missing = sum(value == "" for value in values)
            invalid = sum(value != "" and not _valid_field_value(field, value) for value in values)
            fields[field.name] = {
                "null_count": missing,
                "null_percent": round(100 * missing / len(records), 2) if records else None,
                "distinct_count": len(set(values) - {""}),
                "invalid_format_count": invalid,
                "invalid_format_percent": round(100 * invalid / len(records), 2) if records else None,
            }
        table_pks = [tuple(row.get(key, "") for key in contract.primary_key) for row in records]
        report["tables"][table] = {
            "row_count": len(records),
            "duplicate_primary_key_count": len(table_pks) - len(set(table_pks)),
            "columns": fields,
        }

    reference = reference_state or state
    product_ids = set(reference["products_materials"])
    order_ids = set(reference["orders"])
    issue_descriptions = {
        "P-01": ("Whitespace", "\"  Glass  \""), "P-01b": ("Whitespace", "\" glass \""),
        "P-01c": ("Whitespace", "\" delivered \""), "P-01d": ("Whitespace", "\" RECEIPT \""),
        "P-02": ("Required text missing", "\"\""),
        "P-03": ("Missing or negative price", "-150.00"),
        "P-03b": ("Invalid or negative product reorder level", "-1"),
        "P-04": ("Duplicate source key", "same key in two rows"),
        "P-05": ("Missing or negative stock quantity", "-3"),
        "P-05b": ("Invalid or negative inventory reorder level", "-1"),
        "P-06a": ("Inventory orphan product", "unknown product key"),
        "P-06b": ("Stock-movement orphan product", "unknown product key"), "P-07": ("Invalid date format", "31/31/2026"),
        "P-08": ("Missing or unmapped order status", "unknown-code"), "P-09": ("Missing or negative order total", "-100.00"),
        "P-10": ("Invalid or nonpositive quantity", "0 or -2"),
        "P-11": ("Missing or negative item price", "-20.00"), "P-12a": ("Order-item orphan order", "unknown order key"),
        "P-12b": ("Order-item orphan product", "unknown product key"),
        "P-13": ("Unmapped movement type", "unknown-code"), "P-14": ("Nonpositive movement quantity", "0"),
    }
    def numeric(row: Mapping[str, str], field: str) -> Decimal | None:
        try: return _dec(row.get(field), nullable=True)
        except InvalidOperation: return None
    def whole(row: Mapping[str, str], field: str) -> int | None:
        try: return _integer(row.get(field), nullable=True)
        except InvalidOperation: return None
    def invalid_nonnegative_numeric(row: Mapping[str, str], field: str) -> bool:
        value = numeric(row, field)
        return value is None or value < 0
    def invalid_positive_numeric(row: Mapping[str, str], field: str) -> bool:
        value = numeric(row, field)
        return value is None or value <= 0
    def invalid_nonnegative_whole(row: Mapping[str, str], field: str, *, strictly_positive: bool = False) -> bool:
        value = whole(row, field)
        return value is None or (value <= 0 if strictly_positive else value < 0)
    def finding(issue_id: str, table: str, columns: Sequence[str], rules: Sequence[str], predicate) -> None:
        records = rows_by_table[table]
        count = sum(bool(predicate(row)) for row in records)
        total = len(records)
        issue_type, example = issue_descriptions.get(issue_id, ("Unsupported control character", "[control character]"))
        report["findings"].append({"issue_id": issue_id, "table_name": table, "columns": list(columns),
            "issue_type": issue_type, "illustrative_sample": example, "sample_is_synthetic": True,
            "affected_count": count, "total_records": total,
            "affected_percent": round(100 * count / total, 2) if total else None,
            "rules": list(rules)})

    finding("P-01", "products_materials", ("product_name",), ("C-01",),
            lambda r: (r.get("product_name", "") or "") != (r.get("product_name", "") or "").strip())
    finding("P-01b", "products_materials", ("category",), ("C-01",),
            lambda r: (r.get("category", "") or "") != (r.get("category", "") or "").strip())
    finding("P-01c", "orders", ("status",), ("C-01",),
            lambda r: (r.get("status", "") or "") != (r.get("status", "") or "").strip())
    finding("P-01d", "stock_movements", ("movement_type",), ("C-01",),
            lambda r: (r.get("movement_type", "") or "") != (r.get("movement_type", "") or "").strip())
    finding("P-02", "products_materials", ("product_name",), ("C-02",),
            lambda r: not (r.get("product_name", "") or "").strip())
    finding("P-03", "products_materials", ("unit_price",), ("C-03", "S-03"),
            lambda r: invalid_nonnegative_numeric(r, "unit_price"))
    finding("P-03b", "products_materials", ("reorder_level",), ("C-03", "S-02"),
            lambda r: bool((r.get("reorder_level", "") or "").strip())
            and invalid_nonnegative_whole(r, "reorder_level"))
    finding("P-04", "products_materials", ("product_id",), ("C-04",),
            lambda _r: False)  # Duplicate keys are rejected by Stage 1 before an approved handover.
    finding("P-05", "inventory", ("quantity_on_hand",), ("C-05", "S-02"),
            lambda r: invalid_nonnegative_whole(r, "quantity_on_hand"))
    finding("P-05b", "inventory", ("reorder_level",), ("C-05", "S-02"),
            lambda r: bool((r.get("reorder_level", "") or "").strip())
            and invalid_nonnegative_whole(r, "reorder_level"))
    finding("P-06a", "inventory", ("product_id",), ("C-06",),
            lambda r: r.get("product_id", "") not in product_ids)
    finding("P-06b", "stock_movements", ("product_id",), ("C-06",),
            lambda r: r.get("product_id", "") not in product_ids)
    finding("P-07", "orders", ("order_date",), ("S-01",),
            lambda r: not _valid_field_value(CONTRACTS["orders"].fields[2], r.get("order_date", "")))
    finding("P-08", "orders", ("status",), ("C-07", "S-04"),
            lambda r: (r.get("status", "") or "").strip() not in config["order_status_map"])
    finding("P-09", "orders", ("total_amount",), ("C-12", "S-03"),
            lambda r: invalid_nonnegative_numeric(r, "total_amount"))
    finding("P-10", "order_items", ("quantity",), ("C-08", "S-02"),
            lambda r: invalid_positive_numeric(r, "quantity"))
    finding("P-11", "order_items", ("unit_price",), ("C-09", "S-03"),
            lambda r: invalid_nonnegative_numeric(r, "unit_price"))
    finding("P-12a", "order_items", ("order_id",), ("C-06",),
            lambda r: r.get("order_id", "") not in order_ids)
    finding("P-12b", "order_items", ("product_id",), ("C-06",),
            lambda r: r.get("product_id", "") not in product_ids)
    finding("P-13", "stock_movements", ("movement_type",), ("S-05",),
            lambda r: (r.get("movement_type", "") or "").strip() not in config["movement_type_map"])
    finding("P-14", "stock_movements", ("quantity",), ("C-10", "S-02"),
            lambda r: invalid_nonnegative_whole(r, "quantity", strictly_positive=True))
    for table, records in rows_by_table.items():
        text_fields = [field.name for field in CONTRACTS[table].fields if field.data_type == "character varying"]
        finding("P-15-" + table, table, text_fields, ("C-11",),
                lambda row, fields=text_fields: any(any(ord(ch) < 32 and ch not in "\\t\\n\\r" for ch in (row.get(field, "") or "")) for field in fields))
    return report


def _eligible_unique_rows(
    rows: Sequence[dict[str, Any]], key_fields: Sequence[str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Exclude every copy of a duplicate key; never pick a survivor."""
    key_counts = Counter(tuple(row[field] for field in key_fields) for row in rows)
    duplicate_keys = {key for key, count in key_counts.items() if count > 1}
    eligible = [
        row for row in rows
        if tuple(row[field] for field in key_fields) not in duplicate_keys
    ]
    duplicate_details = [
        {
            "record_key": dict(zip(key_fields, key)),
            "occurrences": key_counts[key],
        }
        for key in sorted(duplicate_keys, key=repr)
    ]
    return eligible, duplicate_details


def _validate_outputs(outputs: Mapping[str, list[dict[str, Any]]], stats: dict[str, Any]) -> list[dict[str, Any]]:
    checks: list[dict[str, Any]] = []

    def add(check_id: str, passed: bool, count: int, severity: str = "CRITICAL", **details: Any) -> None:
        checks.append({"check_id": check_id, "result": "PASS" if passed else "FAIL",
                       "affected_count": count, "severity": severity, **details})

    nullable = {"category", "reorder_level", "updated_at", "customer_id", "reported_total_amount",
                "last_updated", "reference_id", "movement_class"}
    for name, rows in outputs.items():
        fields = OUTPUT_KEY_FIELDS.get(name, (OUTPUT_HEADERS[name][0],))
        keys = [tuple(row[field] for field in fields) for row in rows]
        duplicates = len(keys) - len(set(keys))
        add("V-02:" + name, duplicates == 0, duplicates)
        missing = sum(any(row.get(field) is None for field in OUTPUT_HEADERS[name] if field not in nullable)
                      for row in rows)
        add("V-03:" + name, missing == 0, missing)

    products = {row["product_id"] for row in outputs["dim_product"]}
    orders = {row["order_id"] for row in outputs["dim_order"]}
    order_fk_errors = sum(row["order_id"] not in orders or row["product_id"] not in products
                          for row in outputs["fact_order_item"])
    inventory_fk_errors = sum(row["product_id"] not in products for row in outputs["fact_inventory_snapshot"])
    movement_fk_errors = sum(row["product_id"] not in products for row in outputs["fact_stock_movement"])
    demand_fk_errors = sum(row["product_id"] not in products for row in outputs["agg_monthly_product_demand"])
    movement_agg_fk_errors = sum(row["product_id"] not in products for row in outputs["agg_monthly_product_movement"])
    annual_fk_errors = sum(row["product_id"] not in products for row in outputs["agg_annual_stock_in"])
    referential_errors = order_fk_errors + inventory_fk_errors + movement_fk_errors + demand_fk_errors + movement_agg_fk_errors + annual_fk_errors
    add("V-04", referential_errors == 0, referential_errors,
        details={"order_item": order_fk_errors, "inventory": inventory_fk_errors,
                 "movement": movement_fk_errors, "aggregates": demand_fk_errors + movement_agg_fk_errors + annual_fk_errors})

    format_errors = 0
    format_error_fields: Counter[str] = Counter()
    def format_error(name: str, field: str, count: int = 1) -> None:
        nonlocal format_errors
        format_errors += count
        format_error_fields[f"{name}.{field}"] += count
    for name, rows in outputs.items():
        if any(tuple(row.keys()) != OUTPUT_HEADERS[name] for row in rows):
            format_error(name, "columns", sum(tuple(row.keys()) != OUTPUT_HEADERS[name] for row in rows))
        for row in rows:
            for field, value in row.items():
                if value is None:
                    continue
                if field.endswith("_id") or field in {"quantity", "quantity_sold", "quantity_on_hand", "quantity_in", "quantity_out", "reorder_level", "order_count", "movement_year"}:
                    decimal_quantity = ((name, field) in {("fact_order_item", "quantity"),
                                                          ("agg_monthly_product_demand", "quantity_sold")})
                    if decimal_quantity:
                        if not isinstance(value, Decimal) or not value.is_finite(): format_error(name, field)
                    elif isinstance(value, bool) or not isinstance(value, int):
                        format_error(name, field)
                elif field in {"unit_price", "line_amount", "reported_total_amount", "sales_amount"}:
                    if not isinstance(value, Decimal) or (isinstance(value, Decimal) and not value.is_finite()): format_error(name, field)
            if name == "dim_order":
                try: date.fromisoformat(row["order_date"])
                except (TypeError, ValueError): format_error(name, "order_date")
            if name in {"dim_product", "fact_inventory_snapshot", "fact_stock_movement"}:
                stamp_field = {"dim_product": "updated_at", "fact_inventory_snapshot": "last_updated", "fact_stock_movement": "movement_date"}[name]
                if row[stamp_field] is not None:
                    try: datetime.fromisoformat(row[stamp_field])
                    except (TypeError, ValueError): format_error(name, stamp_field)
            if name == "fact_order_item" and row["order_status"] not in stats["canonical_order_statuses"]:
                format_error(name, "order_status")
            if name == "dim_order" and row["order_status"] not in stats["canonical_order_statuses"]:
                format_error(name, "order_status")
            if name == "fact_stock_movement" and row["movement_direction"] not in {"IN", "OUT"}:
                format_error(name, "movement_direction")
    add("V-05", format_errors == 0, format_errors, details=dict(format_error_fields))

    arithmetic = sum(row["line_amount"] != (row["quantity"] * row["unit_price"]).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                     or row["line_amount"] < 0 for row in outputs["fact_order_item"])
    add("V-06", arithmetic == 0, arithmetic)
    item_counts = stats["records_accepted"].get("order_items", 0)
    add("V-07", item_counts == len(outputs["fact_order_item"]), abs(item_counts - len(outputs["fact_order_item"])))

    expected_demand: dict[tuple[str, int], Decimal] = defaultdict(Decimal)
    for row in outputs["fact_order_item"]:
        if row["order_status"] in stats["eligible_sales_statuses"]:
            expected_demand[(row["order_date"][:7], row["product_id"])] += row["quantity"]
    actual_demand = {(row["order_month"], row["product_id"]): row["quantity_sold"] for row in outputs["agg_monthly_product_demand"]}
    expected_movements: dict[tuple[str, int], dict[str, int]] = defaultdict(lambda: {"IN": 0, "OUT": 0})
    expected_annual: dict[tuple[int, int], int] = defaultdict(int)
    for row in outputs["fact_stock_movement"]:
        expected_movements[(row["movement_month"], row["product_id"])][row["movement_direction"]] += row["quantity"]
        if row["movement_direction"] == "IN": expected_annual[(row["movement_year"], row["product_id"])] += row["quantity"]
    actual_movements = {(row["movement_month"], row["product_id"]): (row["quantity_in"], row["quantity_out"]) for row in outputs["agg_monthly_product_movement"]}
    expected_movements_flat = {key: (value["IN"], value["OUT"]) for key, value in expected_movements.items()}
    actual_annual = {(row["movement_year"], row["product_id"]): row["quantity_in"] for row in outputs["agg_annual_stock_in"]}
    eligible_orders: dict[str, tuple[int, Decimal]] = {}
    for row in outputs["dim_order"]:
        if row["order_status"] in stats["eligible_sales_statuses"] and row["reported_total_amount"] is not None:
            eligible_orders[str(row["order_id"])] = (row["order_date"][:7], row["reported_total_amount"])
    expected_sales: dict[str, list[Any]] = defaultdict(lambda: [0, Decimal("0")])
    for month, amount in eligible_orders.values():
        expected_sales[month][0] += 1
        expected_sales[month][1] += amount
    actual_sales = {row["order_month"]: (row["order_count"], row["sales_amount"]) for row in outputs["agg_monthly_order_sales"]}
    aggregate_errors = int(expected_demand != actual_demand) + int(expected_movements_flat != actual_movements) + int(dict(expected_annual) != actual_annual) + int({k: tuple(v) for k, v in expected_sales.items()} != actual_sales)
    add("V-08", aggregate_errors == 0, aggregate_errors)

    exclusion_audit = stats.get("exclusion_audit", [])
    exclusion_errors = sum(not all(record.get(key) for key in ("table_name", "source_record_id", "rule_id", "reason"))
                           for record in exclusion_audit)
    exclusion_count = sum(stats["records_excluded"].values())
    exclusion_errors += abs(exclusion_count - len(exclusion_audit))
    quarantine_audit = stats.get("quarantine_audit", [])
    rejected_count = sum(stats["records_rejected"].values())
    quarantine_errors = sum(not all(record.get(key) for key in
        ("table_name", "source_record_id", "rule_id", "rejection_reason")) for record in quarantine_audit)
    quarantine_errors += abs(rejected_count - len(quarantine_audit))
    duplicate_count = sum(stats["records_duplicates_removed"].values())
    audit_errors = exclusion_errors + quarantine_errors
    add("V-09", audit_errors == 0, audit_errors,
        details={"excluded_records": exclusion_count, "exclusion_audit_records": len(exclusion_audit),
                 "rejected_records": rejected_count, "quarantine_records": len(quarantine_audit),
                 "removed_duplicate_records": duplicate_count})

    rejected = stats["batch_rejected_rows"]
    read = sum(stats["batch_input_rows"].values())
    rate = rejected / read if read else 0.0
    threshold = stats["rejection_threshold"]
    add("V-10", rate <= threshold, rejected, "REVIEW", rejection_rate=rate, threshold=threshold)

    item_totals: dict[str, Decimal] = defaultdict(Decimal)
    for row in outputs["fact_order_item"]:
        if row["order_status"] in stats["eligible_sales_statuses"]:
            item_totals[str(row["order_id"])] += row["line_amount"]
    order_discrepancies = []
    for order_id, (_month, reported) in eligible_orders.items():
        line_total = item_totals.get(order_id, Decimal("0.00"))
        if reported != line_total:
            order_discrepancies.append({"order_id": order_id, "reported_total": reported, "line_total": line_total,
                                        "difference": reported - line_total})
    difference_total = sum((entry["difference"] for entry in order_discrepancies), Decimal("0.00"))
    discrepancy_reported_total = sum((entry["reported_total"] for entry in order_discrepancies), Decimal("0.00"))
    discrepancy_line_total = sum((entry["line_total"] for entry in order_discrepancies), Decimal("0.00"))
    add("V-11", not order_discrepancies, len(order_discrepancies), "REVIEW",
        discrepancy_count=len(order_discrepancies), difference_total=format(difference_total, "f"),
        reported_total_sum=format(discrepancy_reported_total, "f"),
        line_total_sum=format(discrepancy_line_total, "f"))
    return checks


def _csv_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, Decimal):
        return format(value, "f")
    return str(value)


def _write_outputs(directory: Path, outputs: Mapping[str, list[dict[str, Any]]]) -> dict[str, dict[str, Any]]:
    manifest: dict[str, dict[str, Any]] = {}
    for name, headers in OUTPUT_HEADERS.items():
        path = directory / f"{name}.csv"
        with path.open("x", encoding="utf-8", newline="") as target:
            writer = csv.DictWriter(target, fieldnames=headers, lineterminator="\n", extrasaction="raise")
            writer.writeheader()
            for row in outputs[name]:
                writer.writerow({key: _csv_value(row.get(key)) for key in headers})
            target.flush()
            os.fsync(target.fileno())
        os.chmod(path, 0o600)
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        manifest[path.name] = {"rows": len(outputs[name]), "sha256": digest, "columns": list(headers)}
    return manifest


def _write_log_json(path: Path, payload: Mapping[str, Any]) -> None:
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        with temporary.open("x", encoding="utf-8") as target:
            json.dump(payload, target, sort_keys=True, indent=2)
            target.write("\n")
            target.flush()
            os.fsync(target.fileno())
        os.chmod(temporary, 0o600)
        os.replace(temporary, path)
        os.chmod(path, 0o600)
    finally:
        if temporary.exists():
            temporary.unlink()


def _append_run_event(path: Path, event: Mapping[str, Any]) -> None:
    flags = os.O_WRONLY | os.O_APPEND | os.O_CREAT
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    descriptor = os.open(path, flags, 0o600)
    try:
        with os.fdopen(descriptor, "a", encoding="utf-8") as target:
            target.write(json.dumps(event, sort_keys=True, separators=(",", ":")) + "\n")
            target.flush()
            os.fsync(target.fileno())
        os.chmod(path, 0o600)
    except Exception:
        try:
            os.close(descriptor)
        except OSError:
            pass
        raise


def _empty_dataset_review(
    empty_datasets: Sequence[str], acknowledged: Sequence[str] | None,
    reviewer: str | None, note: str | None,
) -> dict[str, Any]:
    """Require a named human review for every zero-row Stage 3 output dataset."""
    empty = sorted(empty_datasets)
    acknowledged_list = list(acknowledged or [])
    acknowledged_set = set(acknowledged_list)
    reviewer_text = reviewer.strip() if isinstance(reviewer, str) else ""
    note_text = note.strip() if isinstance(note, str) else ""
    invalid_names = sorted(acknowledged_set - set(OUTPUT_HEADERS))
    duplicated_names = len(acknowledged_list) != len(acknowledged_set)
    valid_text = (
        len(reviewer_text) <= 100 and len(note_text) <= 500
        and all(char.isprintable() for char in reviewer_text + note_text)
    )
    valid_review_metadata = bool(reviewer_text) and bool(note_text) and valid_text
    if not empty and not acknowledged_list and not reviewer_text and not note_text:
        return {
            "status": "NOT_REQUIRED", "empty_datasets": [], "reviewer": None,
            "review_note": None,
        }
    reviewed = (
        bool(empty) and acknowledged_set == set(empty) and not invalid_names
        and not duplicated_names and valid_review_metadata
    )
    return {
        "status": "REVIEWED" if reviewed else "REVIEW_REQUIRED",
        "empty_datasets": empty,
        "acknowledged_empty_datasets": sorted(acknowledged_set),
        "reviewer": reviewer_text if valid_review_metadata else None,
        "review_note": note_text if valid_review_metadata else None,
        "invalid_dataset_names": invalid_names,
        "duplicate_acknowledgments": duplicated_names,
    }


def _execute_transformation(input_dir: str | Path, output_dir: str | Path, config_path: str | Path,
                            state_dir: str | Path, *, run_id: str, started: datetime,
                            log_directory: Path, run_context: dict[str, Any],
                            acknowledge_empty_datasets: Sequence[str] | None = None,
                            empty_dataset_reviewer: str | None = None,
                            empty_dataset_review_note: str | None = None) -> dict[str, Any]:
    source = Path(input_dir).expanduser().absolute()
    destination = Path(output_dir).expanduser().absolute()
    state_root = _secure_dir(Path(state_dir).expanduser().absolute(), allow_create=True)
    if destination.exists() or destination.is_symlink():
        raise TransformationError("Output directory already exists; refusing overwrite")
    config = _load_config(config_path)
    manifest, window = _verify_handover(source)
    run_context.update({"parent_run_id": manifest["pipeline_run_id"], "batch_id": manifest["pipeline_run_id"],
                        "extraction_window": window})
    state_path = state_root / "reference_state.json"
    state = {table: {} for table in CONTRACTS}
    if window not in {"full_snapshot", "initial_baseline"}:
        _secure_file(state_path)
        state_file = _json(state_path)
        if state_file.get("schema_version") != 1 or not isinstance(state_file.get("tables"), dict):
            raise TransformationError("Cumulative reference state is incompatible")
        if window.startswith("content_changes_since:"):
            expected_parent = window.partition(":")[2]
            if not expected_parent or state_file.get("last_parent_run_id") != expected_parent:
                raise TransformationError("Incremental handover does not continue the approved Stage 2 reference state")
        state = state_file["tables"]
        if set(state) != set(CONTRACTS) or any(not isinstance(state[t], dict) for t in CONTRACTS):
            raise TransformationError("Cumulative reference state has an invalid table contract")
    candidate, input_counts, batch_changes, deletion_counts = _apply_package(source, window, state)
    run_context["records_read"] = input_counts
    run_context["deletion_row_counts"] = deletion_counts
    batch_state = {table: {record_id: candidate[table][record_id] for record_id in batch_changes[table]}
                   for table in CONTRACTS}
    profile = _profile(batch_state, config, reference_state=candidate)
    profile["cumulative_state"] = _profile(candidate, config, reference_state=candidate)
    outputs, stats, quarantine = _transform(
        candidate, config,
        tracked_records={table: set(changes) for table, changes in batch_changes.items()},
    )
    stats["batch_input_rows"] = input_counts
    stats["batch_rejected_rows"] = sum(
        sum(1 for rejected_row in quarantine
            if rejected_row["table_name"] == table and rejected_row["source_record_id"] in batch_changes[table])
        for table in CONTRACTS
    )
    stats["rejection_threshold"] = config["rejection_threshold"]
    stats["quarantine_audit"] = quarantine
    original_outputs = {name: list(rows) for name, rows in outputs.items()}
    original_checks = _validate_outputs(original_outputs, stats)
    duplicate_output_details: dict[str, list[dict[str, Any]]] = {}
    review_outputs: dict[str, list[dict[str, Any]]] = {}
    for name, rows in original_outputs.items():
        key_fields = OUTPUT_KEY_FIELDS.get(name, (OUTPUT_HEADERS[name][0],))
        eligible_rows, duplicate_details = _eligible_unique_rows(rows, key_fields)
        review_outputs[name] = eligible_rows
        if duplicate_details:
            duplicate_output_details[name] = duplicate_details
    if duplicate_output_details:
        # Keep the rejected review package duplicate-free, while retaining the
        # original critical V-02 failure so no partial result can be handed off.
        outputs = review_outputs
        checks = _validate_outputs(outputs, stats)
        for name, duplicate_details in duplicate_output_details.items():
            check_id = "V-02:" + name
            original = next(item for item in original_checks if item["check_id"] == check_id)
            current = next(item for item in checks if item["check_id"] == check_id)
            current.update(original)
            current["eligible_record_count"] = len(outputs[name])
            current["duplicate_keys"] = duplicate_details
            current["detail"] = "All records for duplicated keys were excluded from this rejected review output; no winner was selected."
    else:
        outputs = original_outputs
        checks = original_checks
    empty_output_datasets = sorted(name for name, rows in outputs.items() if not rows)
    empty_review = _empty_dataset_review(
        empty_output_datasets, acknowledge_empty_datasets,
        empty_dataset_reviewer, empty_dataset_review_note,
    )
    empty_review_passed = empty_review["status"] in {"NOT_REQUIRED", "REVIEWED"}
    checks.append({
        "check_id": "V-12", "result": "PASS" if empty_review_passed else "FAIL",
        "severity": "REVIEW", "affected_count": len(empty_output_datasets),
        "empty_datasets": empty_output_datasets,
        "review_status": empty_review["status"],
        "reviewer": empty_review.get("reviewer"),
    })
    profile["empty_output_datasets_needing_review"] = empty_output_datasets
    profile["empty_dataset_review"] = empty_review
    run_context["empty_output_datasets_needing_review"] = empty_output_datasets
    run_context["empty_dataset_review"] = empty_review
    accepted_ids = {
        "products_materials": {str(row["product_id"]) for row in outputs["dim_product"]},
        "inventory": {str(row["inventory_id"]) for row in outputs["fact_inventory_snapshot"]},
        "orders": {str(row["order_id"]) for row in outputs["dim_order"]},
        "order_items": {str(row["order_item_id"]) for row in outputs["fact_order_item"]},
        "stock_movements": {str(row["movement_id"]) for row in outputs["fact_stock_movement"]},
    }
    rejected_ids = {table: {row["source_record_id"] for row in quarantine if row["table_name"] == table}
                    for table in CONTRACTS}
    batch_accepted_counts: dict[str, int] = {}
    batch_replay_counts: dict[str, int] = {}
    batch_rejected_counts: dict[str, int] = {}
    for table in CONTRACTS:
        accepted_inserts_updates = replayed = rejected_input = unclassified = 0
        for record_id, change in batch_changes[table].items():
            if record_id in rejected_ids[table]:
                rejected_input += 1
            elif record_id in accepted_ids[table]:
                if change == "unchanged_replay": replayed += 1
                else: accepted_inserts_updates += 1
            else:
                unclassified += 1
        source_rows = input_counts[table]
        removed = deletion_counts[table]
        batch_accepted_counts[table] = accepted_inserts_updates
        batch_replay_counts[table] = replayed
        batch_rejected_counts[table] = rejected_input
        reconciled = (source_rows + removed == accepted_inserts_updates + replayed + rejected_input + removed
                      and unclassified == 0)
        checks.append({"check_id": "V-01:" + table, "result": "PASS" if reconciled else "FAIL",
                       "affected_count": unclassified, "severity": "CRITICAL",
                       "input_rows": source_rows, "accepted_insert_or_update_rows": accepted_inserts_updates,
                       "accepted_unchanged_replay_rows": replayed, "rejected_rows": rejected_input,
                       "removed_source_records": removed})
    stats["records_duplicates_removed"] = {table: 0 for table in CONTRACTS}
    stats["input_row_counts"] = input_counts
    stats["deletion_row_counts"] = deletion_counts
    critical_failures = [check["check_id"] for check in checks
                         if check["result"] == "FAIL" and check["severity"] == "CRITICAL"]
    critical_fail = bool(critical_failures)
    error_code = "CRITICAL_VALIDATION_FAILURE" if critical_fail else None
    error_message = ("Critical validation checks failed: " + ", ".join(critical_failures)
                     if critical_fail else None)
    rejected = stats["batch_rejected_rows"]
    read = sum(input_counts.values())
    reject_rate = rejected / read if read else 0.0
    review = any(check["result"] == "FAIL" or check["severity"] == "REVIEW" and check["result"] != "PASS" for check in checks)
    warnings = []
    if reject_rate > config["rejection_threshold"]:
        warnings.append("V-10 rejection rate exceeds configured threshold")
    if not empty_review_passed:
        warnings.append("V-12 empty output datasets require explicit reviewer acknowledgment")
    if critical_fail:
        status = "REJECTED"
    elif warnings or review:
        status = "MANUAL REVIEW"
    else:
        status = "APPROVED"
    run_context.update({"status": status, "records_accepted_insert_or_update": batch_accepted_counts,
                        "records_accepted_unchanged_replay": batch_replay_counts,
                        "records_rejected": batch_rejected_counts,
                        "records_duplicates_removed": stats["records_duplicates_removed"],
                        "records_modified": stats["records_modified"],
                        "records_excluded": stats["records_excluded"],
                        "rules_applied": stats["rules_applied"], "validation_results": checks,
                        "error_code": error_code, "error_message": error_message})
    batch_id = manifest["pipeline_run_id"]
    config_hash = hashlib.sha256(Path(config_path).read_bytes()).hexdigest()
    idempotency_key = hashlib.sha256(
        f"{batch_id}|{window}|{RULE_VERSION}|{config_hash}".encode("utf-8")
    ).hexdigest()
    rejected_at = datetime.now(timezone.utc).isoformat()
    for row in quarantine:
        row.update({"run_id": run_id, "parent_run_id": batch_id, "batch_id": batch_id,
                    "rejected_at": rejected_at})
    exclusion_audit = [{**row, "run_id": run_id, "parent_run_id": batch_id,
                        "batch_id": batch_id, "recorded_at": rejected_at}
                       for row in stats["exclusion_audit"]]
    destination.parent.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=f".{destination.name}.stage-", dir=destination.parent))
    os.chmod(stage, 0o700)
    try:
        output_files = _write_outputs(stage, outputs)
        profile_path = stage / "profile_report.json"
        profile_path.write_text(json.dumps(profile, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        os.chmod(profile_path, 0o600)
        output_files["profile_report.json"] = {"rows": sum(item["row_count"] for item in profile["tables"].values()),
            "sha256": hashlib.sha256(profile_path.read_bytes()).hexdigest(), "columns": []}
        with (stage / "quarantine.csv").open("x", encoding="utf-8", newline="") as target:
            fields = ("run_id", "parent_run_id", "batch_id", "rejected_at", "table_name",
                      "source_record_id", "rule_id", "rejection_reason")
            writer = csv.DictWriter(target, fieldnames=fields, lineterminator="\n")
            writer.writeheader()
            writer.writerows([{field: row.get(field, "") for field in fields} for row in quarantine])
            target.flush(); os.fsync(target.fileno())
        os.chmod(stage / "quarantine.csv", 0o600)
        exclusion_path = stage / "exclusion_audit.json"
        exclusion_path.write_text(json.dumps(exclusion_audit, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        os.chmod(exclusion_path, 0o600)
        output_files["exclusion_audit.json"] = {"rows": len(exclusion_audit),
            "sha256": hashlib.sha256(exclusion_path.read_bytes()).hexdigest(), "columns": []}
        validation = {"status": "FAIL" if critical_fail else "WARNING" if warnings or review else "PASS",
                      "checks": checks, "warnings": warnings,
                      "empty_dataset_review": empty_review,
                      "failure_reasons": ([{"code": error_code, "message": error_message}]
                                          if error_code else []),
                      "rejection_rate": reject_rate,
                      "rejection_threshold": config["rejection_threshold"]}
        validation_path = stage / "validation_report.json"
        validation_path.write_text(json.dumps(validation, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        os.chmod(validation_path, 0o600)
        output_files["quarantine.csv"] = {"rows": len(quarantine), "sha256": hashlib.sha256((stage / "quarantine.csv").read_bytes()).hexdigest(),
                                           "columns": ["run_id", "parent_run_id", "batch_id", "rejected_at", "table_name", "source_record_id", "rule_id", "rejection_reason"]}
        output_files["validation_report.json"] = {"rows": len(checks), "sha256": hashlib.sha256(validation_path.read_bytes()).hexdigest(), "columns": []}
        ended = datetime.now(timezone.utc)
        # Stage 3's loader accepts only a SUCCESS, FULL_CUMULATIVE handover
        # with a `datasets` map and an APPROVED acceptance linked by run/batch.
        # Keep the richer Stage 2 status separately for review/rejection cases.
        loader_status = "SUCCESS" if status == "APPROVED" else status
        loader_datasets = {
            name: {"file": f"{name}.csv", "record_count": output_files[f"{name}.csv"]["rows"],
                  "columns": output_files[f"{name}.csv"]["columns"],
                  "sha256": output_files[f"{name}.csv"]["sha256"]}
            for name in OUTPUT_HEADERS
        }
        run_record = {"run_id": run_id, "attempt_id": run_id, "idempotency_key": idempotency_key,
            "parent_run_id": manifest["pipeline_run_id"], "batch_id": batch_id,
            "extraction_window": window, "snapshot_type": "FULL_CUMULATIVE",
            "source_snapshot_created_at": manifest["source_snapshot_created_at"],
            "started_at": started.isoformat(),
            "ended_at": ended.isoformat(), "duration_seconds": round((ended - started).total_seconds(), 6), "status": loader_status,
            "stage2_acceptance_status": status, "datasets": loader_datasets,
            "records_read": input_counts,
            "records_accepted_insert_or_update": batch_accepted_counts,
            "records_accepted_unchanged_replay": batch_replay_counts,
            "records_rejected": batch_rejected_counts,
            "records_duplicates_removed": stats["records_duplicates_removed"], "records_modified": stats["records_modified"],
            "records_excluded": stats["records_excluded"], "rules_applied": stats["rules_applied"],
            "validation_results": checks, "error_code": error_code, "error_message": error_message,
            "transformation_version": RULE_VERSION, "configuration_sha256": config_hash,
            "input_row_counts": input_counts, "deletion_row_counts": deletion_counts,
            "batch_rejected_rows": stats["batch_rejected_rows"],
            "empty_output_datasets_needing_review": empty_output_datasets,
            "empty_dataset_review": empty_review,
            "rejection_threshold": config["rejection_threshold"],
            "fast_moving_min_monthly_quantity": config["fast_moving_min_monthly_quantity"],
            "log_directory": str(log_directory), "event_log": str(log_directory / "events.jsonl"),
            "output_manifest": output_files, "created_at": ended.isoformat()}
        manifest_path = stage / "manifest.json"
        manifest_path.write_text(json.dumps(run_record, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        os.chmod(manifest_path, 0o600)
        manifest_digest = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
        acceptance = {"run_id": run_id, "parent_run_id": manifest["pipeline_run_id"], "batch_id": batch_id,
                      "decision": "APPROVED" if status == "APPROVED" else status,
                      "acceptance_status": status,
                      "validation_status": validation["status"], "manifest_sha256": manifest_digest,
                      "recorded_at": ended.isoformat(),
                      "rejection_rate": reject_rate, "rejection_threshold": config["rejection_threshold"],
                      "warnings": warnings,
                      "empty_output_datasets_needing_review": empty_output_datasets,
                      "empty_dataset_review": empty_review}
        p = stage / "acceptance.json"; p.write_text(json.dumps(acceptance, sort_keys=True, indent=2) + "\n", encoding="utf-8"); os.chmod(p, 0o600)
        log_manifest = {**run_record, "output_directory": str(destination),
                        "validation_report_file": str(log_directory / "validation_report.json"),
                        "output_info_file": str(log_directory / "output_info.json")}
        _write_log_json(log_directory / "manifest.json", log_manifest)
        _write_log_json(log_directory / "validation_report.json", validation)
        _write_log_json(log_directory / "output_info.json",
                        {"available": True, "output_directory": str(destination),
                         "stage2_acceptance_status": status, "datasets": loader_datasets,
                         "output_manifest": output_files})
        _append_run_event(log_directory / "events.jsonl",
                          {"event": "validation_completed", "run_id": run_id,
                           "timestamp": ended.isoformat(), "status": status,
                           "validation_status": validation["status"],
                           "check_count": len(checks), "records_read": input_counts,
                           "records_rejected": batch_rejected_counts})
        if destination.exists() or destination.is_symlink():
            raise TransformationError("Output destination appeared during transformation")
        os.rename(stage, destination)
        _append_run_event(log_directory / "events.jsonl",
                          {"event": "output_published", "run_id": run_id,
                           "timestamp": datetime.now(timezone.utc).isoformat(),
                           "status": status, "output_directory": str(destination)})
        if status == "APPROVED":
            tmp = state_root / f".reference_state.{uuid.uuid4().hex}.tmp"
            with tmp.open("x", encoding="utf-8") as target:
                json.dump({"schema_version": 1, "last_parent_run_id": manifest["pipeline_run_id"], "tables": candidate}, target, sort_keys=True)
                target.write("\n"); target.flush(); os.fsync(target.fileno())
            os.chmod(tmp, 0o600); os.replace(tmp, state_path)
            ready = {"run_id": run_id, "parent_run_id": manifest["pipeline_run_id"], "acceptance_status": "APPROVED", "created_at": datetime.now(timezone.utc).isoformat()}
            marker = destination / "handover_ready.json"
            marker.write_text(json.dumps(ready, sort_keys=True) + "\n", encoding="utf-8"); os.chmod(marker, 0o600)
        return {"run_id": run_id, "parent_run_id": manifest["pipeline_run_id"], "status": status,
                "output_dir": str(destination), "counts": {name: len(rows) for name, rows in outputs.items()},
                "rejected_count": stats["batch_rejected_rows"], "input_count": read}
    except Exception:
        if stage.exists():
            shutil.rmtree(stage, ignore_errors=True)
        raise


def run_transformation(input_dir: str | Path, output_dir: str | Path, config_path: str | Path,
                       state_dir: str | Path, *, log_dir: str | Path,
                       acknowledge_empty_datasets: Sequence[str] | None = None,
                       empty_dataset_reviewer: str | None = None,
                       empty_dataset_review_note: str | None = None) -> dict[str, Any]:
    started = datetime.now(timezone.utc)
    run_id = "TRF-" + str(uuid.uuid4())
    log_root = _secure_dir(Path(log_dir).expanduser().absolute(), allow_create=True)
    run_directory = log_root / run_id
    run_directory.mkdir(mode=0o700, exist_ok=False)
    os.chmod(run_directory, 0o700)
    events_path = run_directory / "events.jsonl"
    context: dict[str, Any] = {"run_id": run_id, "started_at": started.isoformat()}
    _append_run_event(events_path, {"event": "run_started", "run_id": run_id,
                                    "timestamp": started.isoformat(), "status": "STARTED"})
    try:
        return _execute_transformation(input_dir, output_dir, config_path, state_dir,
                                       run_id=run_id, started=started, log_directory=run_directory,
                                       run_context=context,
                                       acknowledge_empty_datasets=acknowledge_empty_datasets,
                                       empty_dataset_reviewer=empty_dataset_reviewer,
                                       empty_dataset_review_note=empty_dataset_review_note)
    except Exception as exc:
        ended = datetime.now(timezone.utc)
        failure_reason = (str(exc)[:500] if isinstance(exc, TransformationError)
                          else "Unexpected transformation failure; details suppressed")
        failure = {**context, "run_id": run_id, "status": "FAILED",
                   "ended_at": ended.isoformat(),
                   "duration_seconds": round((ended - started).total_seconds(), 6),
                   "error_code": type(exc).__name__, "error_message": failure_reason,
                   "log_directory": str(run_directory), "event_log": str(events_path)}
        try:
            _append_run_event(events_path, {"event": "run_failed", "run_id": run_id,
                                            "timestamp": ended.isoformat(),
                                            "status": "FAILED", "error_code": type(exc).__name__,
                                            "failure_reason": failure_reason})
            _write_log_json(run_directory / "manifest.json", failure)
            _write_log_json(run_directory / "validation_report.json",
                            {"status": "FAIL", "checks": context.get("validation_results", []),
                             "error_code": type(exc).__name__, "failure_reason": failure_reason})
            _write_log_json(run_directory / "output_info.json",
                            {"available": False, "output_directory": str(Path(output_dir).expanduser().absolute())})
        except OSError:
            pass
        raise


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Transform an approved SmartStock Stage 1 handover package")
    parser.add_argument("--input-dir", required=True)
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--config", required=True, help="Owner-only JSON with approved business mappings and thresholds")
    parser.add_argument("--state-dir", required=True, help="Owner-only directory for cumulative Stage 2 reference state")
    parser.add_argument("--log-dir", required=True, help="Owner-only directory for per-run transformation logs")
    parser.add_argument("--acknowledge-empty-dataset", action="append", choices=sorted(OUTPUT_HEADERS),
                        help="Explicitly acknowledge a zero-row output dataset after reviewing its profile; repeat as needed")
    parser.add_argument("--empty-dataset-reviewer", help="Name of the reviewer acknowledging empty outputs")
    parser.add_argument("--empty-dataset-review-note", help="Short reason for accepting the reviewed empty outputs")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        result = run_transformation(args.input_dir, args.output_dir, args.config, args.state_dir,
                                    log_dir=args.log_dir,
                                    acknowledge_empty_datasets=args.acknowledge_empty_dataset,
                                    empty_dataset_reviewer=args.empty_dataset_reviewer,
                                    empty_dataset_review_note=args.empty_dataset_review_note)
    except Exception as exc:
        print(f"Transformation failed: {type(exc).__name__}; details suppressed", file=sys.stderr)
        return 1
    print(f"Transformation {result['run_id']} parent={result['parent_run_id']} status={result['status']} outputs={result['counts']} rejected={result['rejected_count']}/{result['input_count']}")
    return 0 if result["status"] == "APPROVED" else 2


if __name__ == "__main__":
    raise SystemExit(main())
