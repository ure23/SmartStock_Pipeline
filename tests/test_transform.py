# Author: Kim Eduard Saludes (project owner; original suite tracked in Git history)
# Additional test changes: Codie (AI assistant), 2026-12-13
# Date: 2026-12-13
# Test Suite: Stage 2 Transformation
# Description: Check profiling, mappings, quarantines, aggregation, and quality gates.

import csv
import hashlib
import json
import os
import tempfile
import unittest
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from smartstock_pipeline.load_pipeline import validate_handover
from smartstock_pipeline.transform import (
    OUTPUT_HEADERS,
    OUTPUT_KEY_FIELDS,
    DEFAULT_FAST_MOVING_MIN_MONTHLY_QUANTITY,
    DEFAULT_REJECTION_THRESHOLD,
    TransformationError,
    _load_config,
    _apply_package,
    _eligible_unique_rows,
    _profile,
    _transform,
    _validate_outputs,
    run_transformation,
)
from smartstock_pipeline.validate_contract import CONTRACTS


class TransformUnitTests(unittest.TestCase):
    def _write_csv(self, path, headers, rows):
        with path.open("w", encoding="utf-8", newline="") as target:
            writer = csv.writer(target, lineterminator="\n")
            writer.writerow(headers)
            writer.writerows(rows)
        os.chmod(path, 0o600)

    def setUp(self):
        self.config = {
            "reporting_timezone": "Asia/Manila",
            "source_timezone": "Asia/Manila",
            "order_status_map": {"delivered": "DELIVERED", "processing": "PROCESSING", "cancelled": "CANCELLED"},
            "eligible_sales_statuses": ["DELIVERED"],
            "movement_type_map": {"in": "IN", "out": "OUT"},
            "rejection_threshold": 0.1,
            "fast_moving_min_monthly_quantity": 5,
        }
        self.state = {table: {} for table in CONTRACTS}
        self.state["products_materials"]["1"] = {
            "product_id": "1", "product_name": "  Clear Glass ", "category": " glass ",
            "unit_price": "10.00", "reorder_level": "2", "status": "active", "updated_at": "2026-01-01 09:00:00"
        }
        self.state["orders"]["10"] = {"order_id": "10", "customer_id": "8", "order_date": "2026-01-05",
            "status": "delivered", "total_amount": "20.125"}
        self.state["orders"]["11"] = {"order_id": "11", "customer_id": "8", "order_date": "2026-01-06",
            "status": "cancelled", "total_amount": "999.00"}
        self.state["order_items"]["100"] = {"order_item_id": "100", "order_id": "10", "product_id": "1", "quantity": "2", "unit_price": "10.005"}
        self.state["order_items"]["101"] = {"order_item_id": "101", "order_id": "11", "product_id": "1", "quantity": "99", "unit_price": "10"}
        self.state["inventory"]["5"] = {"inventory_id": "5", "product_id": "1", "quantity_on_hand": "2", "reorder_level": "2", "last_updated": "2026-01-08 12:00:00"}
        self.state["stock_movements"]["7"] = {"movement_id": "7", "product_id": "1", "movement_type": "in", "quantity": "3", "movement_date": "2026-01-10 09:00:00", "reference_id": ""}

    def test_config_refuses_unapproved_business_defaults(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            path.write_text(json.dumps({"reporting_timezone": "Asia/Manila"}))
            os.chmod(path, 0o600)
            with self.assertRaises(TransformationError):
                _load_config(path)

    def test_config_uses_adopted_fast_moving_threshold_and_rejects_null(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            config = {
                "reporting_timezone": "Asia/Manila",
                "source_timezone": "Asia/Manila",
                "order_status_map": {"delivered": "DELIVERED"},
                "eligible_sales_statuses": ["DELIVERED"],
                "movement_type_map": {},
            }
            path.write_text(json.dumps(config))
            os.chmod(path, 0o600)
            self.assertEqual(_load_config(path)["fast_moving_min_monthly_quantity"],
                             DEFAULT_FAST_MOVING_MIN_MONTHLY_QUANTITY)
            self.assertEqual(_load_config(path)["rejection_threshold"], DEFAULT_REJECTION_THRESHOLD)

            config["fast_moving_min_monthly_quantity"] = None
            path.write_text(json.dumps(config))
            os.chmod(path, 0o600)
            with self.assertRaisesRegex(TransformationError, "positive integer"):
                _load_config(path)

            config["fast_moving_min_monthly_quantity"] = DEFAULT_FAST_MOVING_MIN_MONTHLY_QUANTITY
            config["rejection_threshold"] = None
            path.write_text(json.dumps(config))
            os.chmod(path, 0o600)
            with self.assertRaisesRegex(TransformationError, "fraction from 0 to 1"):
                _load_config(path)

    def test_fast_moving_classification_uses_inclusive_monthly_threshold(self):
        config = {**self.config, "fast_moving_min_monthly_quantity": DEFAULT_FAST_MOVING_MIN_MONTHLY_QUANTITY}
        self.state["order_items"]["100"]["quantity"] = "9"
        outputs, _stats, _quarantine = _transform(self.state, config)
        self.assertEqual(outputs["agg_monthly_product_demand"][0]["movement_class"], "SLOW_MOVING")

        self.state["order_items"]["100"]["quantity"] = "10"
        outputs, _stats, _quarantine = _transform(self.state, config)
        self.assertEqual(outputs["agg_monthly_product_demand"][0]["movement_class"], "FAST_MOVING")

    def test_fractional_order_quantities_and_order_amount_precision_are_preserved(self):
        config = {**self.config, "fast_moving_min_monthly_quantity": 10}
        self.state["orders"]["10"]["total_amount"] = "20.1256"
        self.state["order_items"]["100"]["quantity"] = "9.75"
        self.state["order_items"]["100"]["unit_price"] = "1.00"

        outputs, stats, quarantine = _transform(self.state, config)
        self.assertEqual(quarantine, [])
        self.assertEqual(outputs["dim_order"][0]["reported_total_amount"], Decimal("20.1256"))
        self.assertEqual(outputs["fact_order_item"][0]["quantity"], Decimal("9.75"))
        self.assertEqual(outputs["agg_monthly_product_demand"][0]["quantity_sold"], Decimal("9.75"))
        self.assertEqual(outputs["agg_monthly_order_sales"][0]["sales_amount"], Decimal("20.1256"))
        self.assertEqual(outputs["agg_monthly_product_demand"][0]["movement_class"], "SLOW_MOVING")
        stats.update({"batch_input_rows": stats["records_read"], "batch_rejected_rows": 0,
                      "rejection_threshold": DEFAULT_REJECTION_THRESHOLD})
        checks = {item["check_id"]: item for item in _validate_outputs(outputs, stats)}
        self.assertEqual(checks["V-05"]["result"], "PASS")
        self.assertEqual(checks["V-08"]["result"], "PASS")
        profile_findings = {item["issue_id"]: item for item in _profile(self.state, config)["findings"]}
        self.assertEqual(profile_findings["P-10"]["affected_count"], 0)

        self.state["order_items"]["100"]["quantity"] = "10.25"
        outputs, _stats, quarantine = _transform(self.state, config)
        self.assertEqual(quarantine, [])
        self.assertEqual(outputs["agg_monthly_product_demand"][0]["quantity_sold"], Decimal("10.25"))
        self.assertEqual(outputs["agg_monthly_product_demand"][0]["movement_class"], "FAST_MOVING")

    def test_rejection_threshold_uses_inclusive_one_percent_boundary(self):
        outputs, stats, _quarantine = _transform(self.state, self.config)
        stats.update({"batch_input_rows": {"orders": 100}, "batch_rejected_rows": 1,
                      "rejection_threshold": DEFAULT_REJECTION_THRESHOLD})
        checks = {item["check_id"]: item for item in _validate_outputs(outputs, stats)}
        self.assertEqual(checks["V-10"]["result"], "PASS")

        stats["batch_rejected_rows"] = 2
        checks = {item["check_id"]: item for item in _validate_outputs(outputs, stats)}
        self.assertEqual(checks["V-10"]["result"], "FAIL")

    def test_blank_required_product_name_is_quarantined_not_fabricated(self):
        self.state["products_materials"]["1"]["product_name"] = "   "

        outputs, stats, quarantine = _transform(self.state, self.config)

        self.assertEqual(outputs["dim_product"], [])
        self.assertEqual(stats["records_rejected"]["products_materials"], 1)
        self.assertTrue(any(row["rule_id"] == "C-02" for row in quarantine))
        self.assertNotIn("Unknown product", repr(outputs))

    def test_transform_outputs_and_reconciles_business_metrics(self):
        outputs, stats, quarantine = _transform(self.state, self.config)
        self.assertEqual(len(quarantine), 0)
        self.assertEqual(outputs["dim_product"][0]["product_name"], "Clear Glass")
        self.assertEqual(outputs["dim_product"][0]["category"], "glass")
        self.assertEqual(outputs["dim_product"][0]["product_status"], "active")
        self.assertEqual(outputs["dim_order"][0]["order_status"], "DELIVERED")
        self.assertEqual(outputs["fact_order_item"][0]["line_amount"].as_tuple().exponent, -2)
        self.assertEqual(outputs["agg_monthly_order_sales"][0]["order_count"], 1)
        self.assertEqual(outputs["agg_monthly_order_sales"][0]["sales_amount"].__str__(), "20.125")
        self.assertEqual(outputs["agg_monthly_product_demand"][0]["quantity_sold"], 2)
        self.assertEqual(outputs["agg_monthly_product_demand"][0]["movement_class"], "SLOW_MOVING")
        self.assertEqual(outputs["fact_inventory_snapshot"][0]["stock_level"], "LOW_STOCK")
        self.assertEqual(outputs["agg_annual_stock_in"][0]["quantity_in"], 3)
        self.assertEqual(stats["records_modified"]["products_materials"], 1)
        self.assertEqual(stats["rules_applied"]["C-01"], 2)
        self.assertEqual(stats["records_excluded"]["orders_status:CANCELLED"], 1)
        self.assertEqual(len(stats["exclusion_audit"]), 2)
        self.assertEqual(set(outputs), set(OUTPUT_HEADERS))

    def test_validation_suite_covers_integrity_types_aggregates_exclusions_and_order_lines(self):
        outputs, stats, quarantine = _transform(self.state, self.config)
        stats.update({"batch_input_rows": stats["records_read"],
                      "batch_rejected_rows": sum(stats["records_rejected"].values()),
                      "rejection_threshold": self.config["rejection_threshold"]})
        checks = {item["check_id"]: item for item in _validate_outputs(outputs, stats)}
        self.assertTrue({"V-02:dim_product", "V-04", "V-05", "V-08", "V-09", "V-11"} <= set(checks))
        self.assertEqual(checks["V-04"]["result"], "PASS")
        self.assertEqual(checks["V-05"]["result"], "PASS")
        self.assertEqual(checks["V-08"]["result"], "PASS")
        self.assertEqual(checks["V-09"]["result"], "PASS")
        self.assertEqual(checks["V-11"]["result"], "FAIL")
        self.assertEqual(checks["V-11"]["discrepancy_count"], 1)

        duplicate_outputs = {
            name: [dict(row) for row in rows]
            for name, rows in outputs.items()
        }
        duplicate_outputs["fact_order_item"].append(dict(duplicate_outputs["fact_order_item"][0]))
        duplicate_checks = {
            item["check_id"]: item for item in _validate_outputs(duplicate_outputs, stats)
        }
        self.assertEqual(duplicate_checks["V-02:fact_order_item"]["result"], "FAIL")

        outputs["fact_order_item"][0]["product_id"] = 999
        outputs["agg_monthly_product_demand"][0]["quantity_sold"] = "2"
        outputs["agg_monthly_order_sales"][0]["sales_amount"] += 1
        checks = {item["check_id"]: item for item in _validate_outputs(outputs, stats)}
        self.assertEqual(checks["V-04"]["result"], "FAIL")
        self.assertEqual(checks["V-05"]["result"], "FAIL")
        self.assertEqual(checks["V-08"]["result"], "FAIL")

    def test_duplicate_key_partition_excludes_every_copy_without_selecting_a_winner(self):
        rows = [
            {"product_id": 1, "product_name": "duplicate A"},
            {"product_id": 1, "product_name": "duplicate B"},
            {"product_id": 2, "product_name": "eligible"},
        ]

        eligible, duplicate_keys = _eligible_unique_rows(rows, OUTPUT_KEY_FIELDS.get("dim_product", ("product_id",)))

        self.assertEqual(eligible, [rows[2]])
        self.assertEqual(duplicate_keys, [
            {"record_key": {"product_id": 1}, "occurrences": 2},
        ])

    def test_profile_reports_rule_linked_aggregate_counts_without_source_samples(self):
        self.state["products_materials"]["1"]["reorder_level"] = ""
        self.state["inventory"]["5"]["reorder_level"] = ""
        profile = _profile(self.state, self.config)
        findings = {item["issue_id"]: item for item in profile["findings"]}
        self.assertEqual(findings["P-01"]["affected_count"], 1)
        self.assertEqual(findings["P-01"]["affected_percent"], 100.0)
        self.assertEqual(findings["P-04"]["affected_count"], 0)
        self.assertEqual((findings["P-04"]["total_records"], findings["P-04"]["affected_percent"]), (1, 0.0))
        self.assertEqual((findings["P-03b"]["affected_count"], findings["P-03b"]["affected_percent"]), (0, 0.0))
        self.assertEqual((findings["P-05b"]["affected_count"], findings["P-05b"]["affected_percent"]), (0, 0.0))
        for table, row_count in {"products_materials": 1, "inventory": 1, "orders": 2,
                                 "order_items": 2, "stock_movements": 1}.items():
            finding = findings[f"P-15-{table}"]
            self.assertEqual((finding["affected_count"], finding["total_records"], finding["affected_percent"]),
                             (0, row_count, 0.0))
        self.assertTrue(all(item["sample_is_synthetic"] for item in profile["findings"]))
        serialized = json.dumps(profile)
        self.assertNotIn("Clear Glass", serialized)

    def test_profile_reports_missing_formats_domain_issues_and_percentages_for_every_table(self):
        self.state["products_materials"]["1"].update({"product_name": "", "category": "", "unit_price": "-1", "reorder_level": "-1"})
        self.state["inventory"]["5"].update({"product_id": "999", "quantity_on_hand": "-2", "reorder_level": "-1"})
        self.state["orders"]["10"].update({"order_date": "32/01/2026", "status": "mystery", "total_amount": "-1"})
        self.state["order_items"]["100"].update({"order_id": "999", "product_id": "999", "quantity": "0", "unit_price": "-1"})
        self.state["stock_movements"]["7"].update({"product_id": "999", "movement_type": "???", "quantity": "0"})

        profile = _profile(self.state, self.config)
        findings = {item["issue_id"]: item for item in profile["findings"]}
        self.assertEqual(set(profile["tables"]), set(CONTRACTS))
        self.assertEqual(profile["tables"]["products_materials"]["columns"]["product_name"]["null_count"], 1)
        self.assertEqual(profile["tables"]["products_materials"]["columns"]["product_name"]["null_percent"], 100.0)
        self.assertEqual(profile["tables"]["orders"]["columns"]["order_date"]["invalid_format_count"], 1)
        self.assertEqual(profile["tables"]["orders"]["columns"]["order_date"]["invalid_format_percent"], 50.0)
        expected = {
            "P-02": (1, 100.0), "P-03": (1, 100.0), "P-03b": (1, 100.0),
            "P-05": (1, 100.0), "P-05b": (1, 100.0),
            "P-06a": (1, 100.0), "P-06b": (1, 100.0), "P-07": (1, 50.0),
            "P-08": (1, 50.0), "P-09": (1, 50.0), "P-10": (1, 50.0),
            "P-11": (1, 50.0), "P-12a": (1, 50.0), "P-12b": (1, 50.0),
            "P-13": (1, 100.0), "P-14": (1, 100.0),
        }
        for issue_id, (count, percent) in expected.items():
            self.assertEqual((findings[issue_id]["affected_count"], findings[issue_id]["affected_percent"]),
                             (count, percent), issue_id)
        self.assertTrue(all(item["sample_is_synthetic"] for item in findings.values()))
        serialized = json.dumps(profile)
        for value in ("mystery", "32/01/2026", "999"):
            self.assertNotIn(value, serialized)

    def test_incremental_merge_classifies_inserts_updates_replays_and_deletions(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp)
            row = ["1", "Glass", "", "10.00", "2", "active", "2026-01-01 09:00:00"]
            updated = ["2", "Updated Glass", "", "11.00", "2", "active", "2026-01-02 09:00:00"]
            inserted = ["3", "New Glass", "", "12.00", "2", "active", "2026-01-03 09:00:00"]
            for table in CONTRACTS:
                self._write_csv(source / f"{table}.csv", CONTRACTS[table].headers,
                                [row, updated, inserted] if table == "products_materials" else [])
            (source / "deletions.csv").write_text("table_name,record_id\nproducts_materials,9\n", encoding="utf-8")
            os.chmod(source / "deletions.csv", 0o600)
            prior = {table: {} for table in CONTRACTS}
            prior["products_materials"]["1"] = {key: value for key, value in zip(CONTRACTS["products_materials"].headers, row)}
            prior["products_materials"]["2"] = {key: value for key, value in zip(CONTRACTS["products_materials"].headers, ["2", "Old Glass", "", "11.00", "2", "active", "2026-01-01 09:00:00"])}
            prior["products_materials"]["9"] = {"product_id": "9"}
            candidate, counts, changes, removed = _apply_package(source, "content_changes_since:parent", prior)
            self.assertEqual(counts["products_materials"], 3)
            self.assertEqual(changes["products_materials"]["1"], "unchanged_replay")
            self.assertEqual(changes["products_materials"]["2"], "update")
            self.assertEqual(changes["products_materials"]["3"], "insert")
            self.assertEqual(removed["products_materials"], 1)
            self.assertNotIn("9", candidate["products_materials"])
            self.assertEqual(candidate["products_materials"]["2"]["product_name"], "Updated Glass")

            self._write_csv(source / "products_materials.csv", CONTRACTS["products_materials"].headers,
                            [row, row])
            with self.assertRaises(TransformationError):
                _apply_package(source, "content_changes_since:parent", prior)

    def test_invalid_rows_are_quarantined_and_unmapped_types_not_guessed(self):
        self.state["stock_movements"]["8"] = {"movement_id": "8", "product_id": "1", "movement_type": "transfer", "quantity": "4", "movement_date": "2026-01-10 09:00:00", "reference_id": ""}
        self.state["orders"]["12"] = {"order_id": "12", "customer_id": "8", "order_date": "2026-01-09", "status": "mystery", "total_amount": "5"}
        _outputs, stats, quarantine = _transform(self.state, self.config)
        self.assertEqual(stats["records_rejected"]["stock_movements"], 1)
        self.assertEqual(stats["records_rejected"]["orders"], 1)
        self.assertEqual({row["rule_id"] for row in quarantine}, {"S-05", "C-07"})
        self.assertNotIn("mystery", json.dumps(quarantine))


class TransformPackageTests(unittest.TestCase):
    def _write_csv(self, path, headers, rows):
        with path.open("w", encoding="utf-8", newline="") as target:
            writer = csv.writer(target, lineterminator="\n")
            writer.writerow(headers)
            writer.writerows(rows)
        os.chmod(path, 0o600)

    def _make_handover(self, root, name, run_id, window, files):
        handover = root / name
        handover.mkdir(mode=0o700)
        for table in CONTRACTS:
            self._write_csv(handover / f"{table}.csv", CONTRACTS[table].headers, files.get(table, []))
        if window != "full_snapshot":
            tombstones = handover / "deletions.csv"
            tombstones.write_text("table_name,record_id\n", encoding="utf-8")
            os.chmod(tombstones, 0o600)
        log_dir = root / "logs"
        log_dir.mkdir(mode=0o700, exist_ok=True)
        log_path = log_dir / f"{run_id}.json"
        log_path.write_text(json.dumps({"pipeline_run_id": run_id, "extraction_status": "SUCCESS",
            "validation_result": "PASS", "acceptance_status": "APPROVED"}))
        os.chmod(log_path, 0o600)
        counts = {table: len(files.get(table, [])) for table in CONTRACTS}
        manifest = {"pipeline_run_id": run_id, "extraction_window": window, "created_at": "2026-01-01T00:00:00Z",
                    "validation_result": "PASS", "acceptance_status": "APPROVED", "log_ref": str(log_path), "extracted_row_counts": counts}
        payloads = (("extraction_metadata.json", manifest),
                    ("acceptance.json", {"pipeline_run_id": run_id, "acceptance_status": "APPROVED"}),
                    ("handover_ready.json", {"pipeline_run_id": run_id, "acceptance_status": "APPROVED", "handover_status": "APPROVED"}))
        for filename, payload in payloads:
            path = handover / filename
            path.write_text(json.dumps(payload))
            os.chmod(path, 0o600)
        return handover

    def _run_transformation(self, input_dir, output_dir, config_path, state_dir, **review_options):
        log_dir = Path(output_dir).parent / "transformation-logs"
        return run_transformation(input_dir, output_dir, config_path, state_dir,
                                  log_dir=log_dir, **review_options)

    def test_profile_runs_before_transformation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            handover = self._make_handover(
                root, "input", "RUN-PROFILE-ORDER", "full_snapshot",
                {"products_materials": [["1", "Glass", "", "10.00", "2", "active", "2026-01-01 09:00:00"]]},
            )
            config_path = root / "config.json"
            config_path.write_text(json.dumps(self_config()))
            os.chmod(config_path, 0o600)
            events = []

            def profile(*args, **kwargs):
                events.append("profile")
                return _profile(*args, **kwargs)

            def transform(*args, **kwargs):
                events.append("transform")
                return _transform(*args, **kwargs)

            with patch("smartstock_pipeline.transform._profile", side_effect=profile), \
                    patch("smartstock_pipeline.transform._transform", side_effect=transform):
                self._run_transformation(handover, root / "output", config_path, root / "state")

            self.assertEqual(events, ["profile", "profile", "transform"])

    def test_stage1_snapshot_timestamp_must_be_timezone_aware(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            handover = self._make_handover(root, "input", "RUN-NAIVE-TIMESTAMP", "full_snapshot", {})
            metadata_path = handover / "extraction_metadata.json"
            metadata = json.loads(metadata_path.read_text())
            metadata["created_at"] = "2026-01-01T00:00:00"
            metadata_path.write_text(json.dumps(metadata))
            config_path = root / "config.json"
            config_path.write_text(json.dumps(self_config()))
            os.chmod(config_path, 0o600)
            output = root / "output"
            with self.assertRaisesRegex(TransformationError, "timezone-aware"):
                self._run_transformation(handover, output, config_path, root / "state")
            self.assertFalse(output.exists())

    def test_full_snapshot_package_publishes_approved_outputs_and_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            handover = root / "input"
            handover.mkdir(mode=0o700)
            files = {
                "products_materials": [["1", "  Glass  ", "", "10.00", "2", "active", "2026-01-01T09:00:00"]],
                "inventory": [],
                "orders": [["1", "", "2026-01-05", " delivered ", "10.00"]],
                "order_items": [["1", "1", "1", "1", "10.00"]],
                "stock_movements": [],
            }
            for table, rows in files.items():
                self._write_csv(handover / f"{table}.csv", CONTRACTS[table].headers, rows)
            run_id = "RUN-test-1"
            log_dir = root / "logs"
            log_dir.mkdir(mode=0o700)
            log_path = log_dir / "extract.json"
            log_path.write_text(json.dumps({"pipeline_run_id": run_id, "extraction_status": "SUCCESS",
                "validation_result": "PASS", "acceptance_status": "APPROVED"}))
            os.chmod(log_path, 0o600)
            manifest = {"pipeline_run_id": run_id, "extraction_window": "full_snapshot", "created_at": "2026-01-01T00:00:00Z",
                        "validation_result": "PASS", "acceptance_status": "APPROVED", "log_ref": str(log_path),
                        "extracted_row_counts": {k: len(v) for k, v in files.items()}}
            acceptance = {"pipeline_run_id": run_id, "acceptance_status": "APPROVED"}
            marker = {"pipeline_run_id": run_id, "acceptance_status": "APPROVED", "handover_status": "APPROVED"}
            for name, payload in (("extraction_metadata.json", manifest), ("acceptance.json", acceptance), ("handover_ready.json", marker)):
                path = handover / name; path.write_text(json.dumps(payload)); os.chmod(path, 0o600)
            config_path = root / "config.json"
            config = {"reporting_timezone": "Asia/Manila", "source_timezone": "Asia/Manila",
                      "order_status_map": {"delivered": "DELIVERED"}, "eligible_sales_statuses": ["DELIVERED"],
                      "movement_type_map": {}}
            config_path.write_text(json.dumps(config)); os.chmod(config_path, 0o600)
            state_dir, output = root / "state", root / "output"
            empty_outputs = ["agg_annual_stock_in", "agg_monthly_product_movement",
                             "fact_inventory_snapshot", "fact_stock_movement"]
            review_output = root / "review-output"
            review_result = self._run_transformation(handover, review_output, config_path, state_dir)
            self.assertEqual(review_result["status"], "MANUAL REVIEW")
            self.assertFalse((review_output / "handover_ready.json").exists())
            self.assertFalse((state_dir / "reference_state.json").exists())
            review_profile = json.loads((review_output / "profile_report.json").read_text())
            self.assertEqual(review_profile["empty_output_datasets_needing_review"], empty_outputs)
            review_validation = json.loads((review_output / "validation_report.json").read_text())
            empty_check = next(item for item in review_validation["checks"] if item["check_id"] == "V-12")
            self.assertEqual(empty_check["result"], "FAIL")

            result = self._run_transformation(
                handover, output, config_path, state_dir,
                acknowledge_empty_datasets=empty_outputs,
                empty_dataset_reviewer="synthetic-reviewer",
                empty_dataset_review_note="Reviewed zero-row inventory and stock movement outputs for this fixture.",
            )
            self.assertEqual(result["status"], "APPROVED", (output / "validation_report.json").read_text())
            self.assertTrue((output / "handover_ready.json").is_file())
            self.assertTrue((state_dir / "reference_state.json").is_file())
            self.assertEqual(stat_mode(output), 0o700)
            self.assertEqual(stat_mode(output / "fact_order_item.csv"), 0o600)
            profile_path = output / "profile_report.json"
            self.assertEqual(stat_mode(profile_path), 0o600)
            profile = json.loads(profile_path.read_text())
            self.assertEqual(set(profile["tables"]), set(CONTRACTS))
            self.assertEqual(profile["empty_tables_needing_review"], ["inventory", "stock_movements"])
            self.assertEqual(profile["empty_output_datasets_needing_review"], empty_outputs)
            self.assertEqual(profile["empty_dataset_review"]["status"], "REVIEWED")
            self.assertEqual(profile["empty_dataset_review"]["reviewer"], "synthetic-reviewer")
            self.assertEqual(profile["tables"]["products_materials"]["row_count"], 1)
            for finding in profile["findings"]:
                self.assertTrue({"affected_count", "total_records", "affected_percent", "rules"} <= set(finding))
            profile_findings = {item["issue_id"]: item for item in profile["findings"]}
            self.assertEqual(profile_findings["P-01"]["affected_count"], 1)
            self.assertEqual(profile_findings["P-01c"]["affected_count"], 1)
            manifest = json.loads((output / "manifest.json").read_text())
            self.assertEqual(manifest["fast_moving_min_monthly_quantity"], DEFAULT_FAST_MOVING_MIN_MONTHLY_QUANTITY)
            self.assertEqual(manifest["rejection_threshold"], DEFAULT_REJECTION_THRESHOLD)
            self.assertEqual(manifest["rules_applied"], {"C-01": 2})
            self.assertEqual(manifest["records_modified"], {
                "products_materials": 1, "inventory": 0, "orders": 1,
                "order_items": 0, "stock_movements": 0,
            })
            check_ids = {item["check_id"] for item in manifest["validation_results"]}
            expected_validation_ids = (
                {f"V-01:{table}" for table in CONTRACTS}
                | {f"V-02:{name}" for name in OUTPUT_HEADERS}
                | {f"V-03:{name}" for name in OUTPUT_HEADERS}
                | {f"V-{number:02d}" for number in range(4, 12)}
            )
            self.assertTrue(expected_validation_ids <= check_ids)
            validation_report = json.loads((output / "validation_report.json").read_text())
            self.assertEqual(validation_report["status"], "PASS")
            self.assertTrue(all(item["result"] == "PASS" for item in validation_report["checks"]))
            self.assertEqual(manifest["batch_id"], run_id)
            self.assertEqual(manifest["attempt_id"], result["run_id"])
            self.assertTrue(manifest["idempotency_key"])
            self.assertEqual(manifest["status"], "SUCCESS")
            self.assertEqual(manifest["snapshot_type"], "FULL_CUMULATIVE")
            self.assertEqual(manifest["source_snapshot_created_at"], "2026-01-01T00:00:00Z")
            self.assertEqual(set(manifest["datasets"]), set(OUTPUT_HEADERS))
            log_directory = root / "transformation-logs" / manifest["run_id"]
            self.assertEqual(stat_mode(root / "transformation-logs"), 0o700)
            self.assertEqual(stat_mode(log_directory), 0o700)
            log_manifest = json.loads((log_directory / "manifest.json").read_text())
            self.assertEqual(log_manifest["parent_run_id"], run_id)
            self.assertEqual(log_manifest["batch_id"], run_id)
            self.assertEqual(log_manifest["extraction_window"], "full_snapshot")
            self.assertTrue(log_manifest["started_at"])
            self.assertTrue(log_manifest["ended_at"])
            started_at = datetime.fromisoformat(log_manifest["started_at"])
            ended_at = datetime.fromisoformat(log_manifest["ended_at"])
            self.assertIsNotNone(started_at.tzinfo)
            self.assertGreaterEqual(ended_at, started_at)
            self.assertEqual(log_manifest["records_read"]["orders"], 1)
            self.assertEqual(log_manifest["records_accepted_insert_or_update"]["orders"], 1)
            self.assertEqual(log_manifest["records_rejected"]["orders"], 0)
            self.assertEqual(log_manifest["records_modified"], manifest["records_modified"])
            self.assertEqual(log_manifest["rules_applied"], manifest["rules_applied"])
            self.assertEqual(log_manifest["validation_results"], manifest["validation_results"])
            self.assertEqual(stat_mode(log_directory / "manifest.json"), 0o600)
            self.assertEqual(stat_mode(log_directory / "validation_report.json"), 0o600)
            self.assertEqual(json.loads((log_directory / "validation_report.json").read_text()),
                             json.loads((output / "validation_report.json").read_text()))
            output_info = json.loads((log_directory / "output_info.json").read_text())
            self.assertTrue(output_info["available"])
            self.assertEqual(set(output_info["datasets"]), set(OUTPUT_HEADERS))
            events = [json.loads(line) for line in (log_directory / "events.jsonl").read_text().splitlines()]
            self.assertEqual([event["event"] for event in events],
                             ["run_started", "validation_completed", "output_published"])
            acceptance_out = json.loads((output / "acceptance.json").read_text())
            self.assertEqual(acceptance_out["decision"], "APPROVED")
            self.assertEqual(acceptance_out["run_id"], manifest["run_id"])
            self.assertEqual(acceptance_out["batch_id"], manifest["batch_id"])
            self.assertEqual(acceptance_out["manifest_sha256"], hashlib.sha256((output / "manifest.json").read_bytes()).hexdigest())
            load_manifest, load_paths, load_counts, _ = validate_handover(output)
            self.assertEqual(set(load_paths), set(OUTPUT_HEADERS))
            self.assertEqual(set(load_counts), set(OUTPUT_HEADERS))
            self.assertEqual(load_manifest["empty_dataset_review"]["status"], "REVIEWED")
            for dataset_name, entry in manifest["datasets"].items():
                self.assertEqual(entry["file"], f"{dataset_name}.csv")
                self.assertEqual(entry["columns"], list(OUTPUT_HEADERS[dataset_name]))
                self.assertEqual(entry["record_count"], manifest["output_manifest"][entry["file"]]["rows"])
                self.assertEqual(entry["sha256"], manifest["output_manifest"][entry["file"]]["sha256"])
            with (output / "quarantine.csv").open(newline="") as source:
                quarantine = list(csv.DictReader(source))
            self.assertEqual(quarantine, [])
            self.assertEqual(json.loads((output / "exclusion_audit.json").read_text()), [])
            with (output / "dim_product.csv").open(newline="") as source:
                product = next(csv.DictReader(source))
            self.assertEqual(product["product_name"], "Glass")
            self.assertEqual(product["updated_at"], "2026-01-01 09:00:00+08:00")
            with (output / "dim_order.csv").open(newline="") as source:
                order = next(csv.DictReader(source))
            self.assertEqual(order["order_status"], "DELIVERED")
            with (output / "agg_monthly_order_sales.csv").open(newline="") as source:
                rows = list(csv.DictReader(source))
            self.assertEqual(rows[0]["sales_amount"], "10.00")
            retry_output = root / "retry-output"
            retry = self._run_transformation(
                handover, retry_output, config_path, state_dir,
                acknowledge_empty_datasets=empty_outputs,
                empty_dataset_reviewer="synthetic-reviewer",
                empty_dataset_review_note="Reviewed zero-row inventory and stock movement outputs for this fixture.",
            )
            retry_manifest = json.loads((retry_output / "manifest.json").read_text())
            self.assertEqual(retry["status"], "APPROVED")
            self.assertNotEqual(retry_manifest["attempt_id"], manifest["attempt_id"])
            self.assertEqual(retry_manifest["idempotency_key"], manifest["idempotency_key"])
            for name in OUTPUT_HEADERS:
                self.assertEqual(
                    retry_manifest["output_manifest"][f"{name}.csv"]["sha256"],
                    manifest["output_manifest"][f"{name}.csv"]["sha256"],
                )

    def test_bad_marker_fails_before_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "input"; source.mkdir(mode=0o700)
            # Minimal corrupt package must be rejected before CSV processing.
            for name, payload in (("extraction_metadata.json", {"pipeline_run_id": "a", "validation_result": "PASS", "acceptance_status": "APPROVED", "extraction_window": "full_snapshot"}),
                                  ("acceptance.json", {"pipeline_run_id": "a", "acceptance_status": "APPROVED"}),
                                  ("handover_ready.json", {"pipeline_run_id": "b", "acceptance_status": "APPROVED", "handover_status": "APPROVED"})):
                path = source / name; path.write_text(json.dumps(payload)); os.chmod(path, 0o600)
            config = Path(tmp) / "config.json"; config.write_text(json.dumps(self_config())); os.chmod(config, 0o600)
            with self.assertRaises(TransformationError):
                self._run_transformation(source, Path(tmp) / "out", config, Path(tmp) / "state")
            self.assertFalse((Path(tmp) / "out").exists())
            run_directories = list((Path(tmp) / "transformation-logs").iterdir())
            self.assertEqual(len(run_directories), 1)
            failure_manifest = json.loads((run_directories[0] / "manifest.json").read_text())
            self.assertEqual(failure_manifest["status"], "FAILED")
            self.assertEqual(failure_manifest["error_code"], "TransformationError")
            self.assertIn("must match and be APPROVED", failure_manifest["error_message"])
            failure_events = [json.loads(line) for line in (run_directories[0] / "events.jsonl").read_text().splitlines()]
            self.assertEqual([event["event"] for event in failure_events], ["run_started", "run_failed"])
            self.assertEqual(json.loads((run_directories[0] / "validation_report.json").read_text())["status"], "FAIL")
            self.assertFalse(json.loads((run_directories[0] / "output_info.json").read_text())["available"])

    def test_rejection_default_controls_final_acceptance_at_one_percent_boundary(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config_path = root / "config.json"
            config_path.write_text(json.dumps(self_config()))
            os.chmod(config_path, 0o600)

            for rejected_count, expected_status in ((1, "APPROVED"), (2, "MANUAL REVIEW")):
                order_rows = [
                    [str(order_id), "", "2026-01-05",
                     "unmapped-status" if order_id <= rejected_count else "delivered", "0.00"]
                    for order_id in range(1, 101)
                ]
                handover = self._make_handover(
                    root, f"input-{rejected_count}", f"RUN-THRESHOLD-{rejected_count}", "full_snapshot",
                    {"orders": order_rows},
                )
                output, state_dir = root / f"output-{rejected_count}", root / f"state-{rejected_count}"
                empty_outputs = [
                    "agg_annual_stock_in", "agg_monthly_product_demand",
                    "agg_monthly_product_movement", "dim_product", "fact_inventory_snapshot",
                    "fact_order_item", "fact_stock_movement",
                ]
                result = self._run_transformation(
                    handover, output, config_path, state_dir,
                    acknowledge_empty_datasets=empty_outputs,
                    empty_dataset_reviewer="synthetic-reviewer",
                    empty_dataset_review_note="Reviewed zero-row outputs for the synthetic order-only fixture.",
                )
                self.assertEqual(result["status"], expected_status)
                validation = json.loads((output / "validation_report.json").read_text())
                v10 = next(check for check in validation["checks"] if check["check_id"] == "V-10")
                self.assertEqual(v10["rejection_rate"], rejected_count / 100)
                self.assertEqual(v10["threshold"], DEFAULT_REJECTION_THRESHOLD)
                self.assertEqual((output / "handover_ready.json").exists(), rejected_count == 1)

    def test_missing_required_values_above_existing_rejection_threshold_hold_for_review(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config_path = root / "config.json"
            config_path.write_text(json.dumps(self_config()))
            os.chmod(config_path, 0o600)
            products = [
                [str(product_id), "" if product_id <= 2 else f"Synthetic product {product_id}",
                 "", "10.00", "2", "active", "2026-01-01 09:00:00"]
                for product_id in range(1, 101)
            ]
            handover = self._make_handover(
                root, "missing-required-values", "RUN-MISSING-THRESHOLD", "full_snapshot",
                {"products_materials": products},
            )
            output = root / "output"
            result = self._run_transformation(handover, output, config_path, root / "state")

            self.assertEqual(result["status"], "MANUAL REVIEW")
            self.assertFalse((output / "handover_ready.json").exists())
            profile = json.loads((output / "profile_report.json").read_text())
            missing_names = next(item for item in profile["findings"] if item["issue_id"] == "P-02")
            self.assertEqual((missing_names["affected_count"], missing_names["total_records"]), (2, 100))
            validation = json.loads((output / "validation_report.json").read_text())
            rejection_check = next(item for item in validation["checks"] if item["check_id"] == "V-10")
            self.assertEqual(rejection_check["result"], "FAIL")
            self.assertEqual(rejection_check["severity"], "REVIEW")
            self.assertEqual(rejection_check["affected_count"], 2)
            self.assertEqual(rejection_check["rejection_rate"], 0.02)
            self.assertEqual(rejection_check["threshold"], DEFAULT_REJECTION_THRESHOLD)

    def test_rejected_review_output_excludes_all_duplicate_key_copies(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config_path = root / "config.json"
            config_path.write_text(json.dumps(self_config()))
            os.chmod(config_path, 0o600)
            products = [
                ["1", "Synthetic duplicate product", "Demo", "2.50", "3", "active", "2026-01-01 00:00:00"],
                ["2", "Synthetic eligible product", "Demo", "4.25", "2", "active", "2026-01-01 00:00:00"],
            ]
            handover = self._make_handover(
                root, "duplicate-output", "RUN-DUPLICATE-OUTPUT", "full_snapshot",
                {"products_materials": products},
            )
            def product(product_id, name, price):
                return {
                    "product_id": product_id, "product_name": name, "category": "Demo",
                    "unit_price": Decimal(price), "reorder_level": 2,
                    "product_status": "active", "updated_at": None,
                }

            outputs = {name: [] for name in OUTPUT_HEADERS}
            outputs["dim_product"] = [
                product(1, "Synthetic duplicate A", "2.50"),
                product(1, "Synthetic duplicate B", "2.50"),
                product(2, "Synthetic eligible product", "4.25"),
            ]
            stats = {
                "records_read": {}, "records_accepted": {}, "records_rejected": {},
                "records_modified": {}, "records_duplicates_removed": {},
                "records_excluded": {}, "rules_applied": {}, "exclusion_audit": [],
                "canonical_order_statuses": {"DELIVERED"},
                "eligible_sales_statuses": {"DELIVERED"},
            }
            empty_outputs = [name for name in OUTPUT_HEADERS if name != "dim_product"]
            output = root / "rejected-output"

            with patch("smartstock_pipeline.transform._transform", return_value=(outputs, stats, [])):
                result = self._run_transformation(
                    handover, output, config_path, root / "state",
                    acknowledge_empty_datasets=empty_outputs,
                    empty_dataset_reviewer="synthetic-reviewer",
                    empty_dataset_review_note="Checked zero-row review outputs for this synthetic duplicate-key test.",
                )

            self.assertEqual(result["status"], "REJECTED")
            self.assertFalse((output / "handover_ready.json").exists())
            self.assertFalse((root / "state" / "reference_state.json").exists())
            validation = json.loads((output / "validation_report.json").read_text())
            duplicate_check = next(
                item for item in validation["checks"] if item["check_id"] == "V-02:dim_product"
            )
            self.assertEqual((duplicate_check["result"], duplicate_check["affected_count"]), ("FAIL", 1))
            self.assertEqual(duplicate_check["eligible_record_count"], 1)
            self.assertEqual(duplicate_check["duplicate_keys"], [
                {"record_key": {"product_id": 1}, "occurrences": 2},
            ])
            with (output / "dim_product.csv").open(newline="") as source:
                eligible_rows = list(csv.DictReader(source))
            self.assertEqual([row["product_id"] for row in eligible_rows], ["2"])

    def test_incremental_approved_update_and_unchanged_replay_are_reconciled(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config_path = root / "config.json"
            config_path.write_text(json.dumps(self_config()))
            os.chmod(config_path, 0o600)
            baseline_files = {
                "products_materials": [["1", "Glass", "", "10.00", "2", "active", "2026-01-01 09:00:00"]],
                "orders": [["1", "", "2026-01-05", "delivered", "10.00"]],
                "order_items": [["1", "1", "1", "1", "10.00"]],
            }
            baseline = self._make_handover(root, "baseline", "RUN-BASE", "full_snapshot", baseline_files)
            state_dir = root / "state"
            empty_outputs = ["agg_annual_stock_in", "agg_monthly_product_movement",
                             "fact_inventory_snapshot", "fact_stock_movement"]
            review_options = {
                "acknowledge_empty_datasets": empty_outputs,
                "empty_dataset_reviewer": "synthetic-reviewer",
                "empty_dataset_review_note": "Reviewed zero-row inventory and stock movement outputs for this fixture.",
            }
            first = self._run_transformation(
                baseline, root / "baseline-out", config_path, state_dir, **review_options
            )
            self.assertEqual(first["status"], "APPROVED")

            updated_product = ["1", "Glass Updated", "", "10.00", "2", "active", "2026-01-02 09:00:00"]
            delta = self._make_handover(root, "delta", "RUN-DELTA", "content_changes_since:RUN-BASE",
                                        {"products_materials": [updated_product]})
            updated = self._run_transformation(
                delta, root / "delta-out", config_path, state_dir, **review_options
            )
            self.assertEqual(updated["status"], "APPROVED")
            delta_manifest = json.loads((root / "delta-out" / "manifest.json").read_text())
            product_check = next(check for check in delta_manifest["validation_results"]
                                 if check["check_id"] == "V-01:products_materials")
            self.assertEqual(product_check["accepted_insert_or_update_rows"], 1)
            self.assertEqual(product_check["accepted_unchanged_replay_rows"], 0)
            with (root / "delta-out" / "dim_product.csv").open(newline="") as source:
                self.assertEqual(next(csv.DictReader(source))["product_name"], "Glass Updated")
            with self.assertRaises(TransformationError):
                self._run_transformation(
                    delta, root / "delta-replay-out", config_path, state_dir, **review_options
                )
            self.assertFalse((root / "delta-replay-out").exists())

            replay = self._make_handover(root, "replay", "RUN-REPLAY", "content_changes_since:RUN-DELTA",
                                         {"products_materials": [updated_product]})
            replay_result = self._run_transformation(
                replay, root / "replay-out", config_path, state_dir, **review_options
            )
            self.assertEqual(replay_result["status"], "APPROVED")
            replay_manifest = json.loads((root / "replay-out" / "manifest.json").read_text())
            replay_check = next(check for check in replay_manifest["validation_results"]
                                if check["check_id"] == "V-01:products_materials")
            self.assertEqual(replay_check["accepted_unchanged_replay_rows"], 1)

    def test_incremental_update_rebuilds_historical_aggregates_without_duplicate_rows(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config_path = root / "config.json"
            config_path.write_text(json.dumps(self_config()))
            os.chmod(config_path, 0o600)
            base_files = {
                "products_materials": [["1", " Glass ", "", "10.00", "2", "active", "2026-01-01 09:00:00"]],
                "orders": [["10", "", "2026-01-05", "delivered", "20.00"]],
                "order_items": [["100", "10", "1", "2", "10.00"]],
            }
            baseline = self._make_handover(root, "baseline", "RUN-AGG-BASE", "full_snapshot", base_files)
            state_dir = root / "state"
            empty_outputs = ["agg_annual_stock_in", "agg_monthly_product_movement",
                             "fact_inventory_snapshot", "fact_stock_movement"]
            review_options = {
                "acknowledge_empty_datasets": empty_outputs,
                "empty_dataset_reviewer": "synthetic-reviewer",
                "empty_dataset_review_note": "Reviewed zero-row inventory and stock movement outputs for this fixture.",
            }
            self._run_transformation(
                baseline, root / "baseline-out", config_path, state_dir, **review_options
            )

            delta = self._make_handover(
                root, "delta", "RUN-AGG-DELTA", "content_changes_since:RUN-AGG-BASE",
                {"orders": [["10", "", "2026-01-05", " delivered ", "30.00"]],
                 "order_items": [["100", "10", "1", "3", "10.00"]]},
            )
            output = root / "delta-out"
            result = self._run_transformation(delta, output, config_path, state_dir, **review_options)
            self.assertEqual(result["status"], "APPROVED")
            delta_manifest = json.loads((output / "manifest.json").read_text())
            self.assertEqual(delta_manifest["records_modified"], {
                "products_materials": 0, "inventory": 0, "orders": 1,
                "order_items": 0, "stock_movements": 0,
            })
            self.assertEqual(delta_manifest["rules_applied"], {"C-01": 1})

            with (output / "dim_order.csv").open(newline="") as source:
                orders = list(csv.DictReader(source))
            with (output / "fact_order_item.csv").open(newline="") as source:
                items = list(csv.DictReader(source))
            with (output / "agg_monthly_order_sales.csv").open(newline="") as source:
                sales = list(csv.DictReader(source))
            with (output / "agg_monthly_product_demand.csv").open(newline="") as source:
                demand = list(csv.DictReader(source))

            self.assertEqual(len(orders), 1)
            self.assertEqual(len(items), 1)
            self.assertEqual(len(sales), 1)
            self.assertEqual((sales[0]["order_count"], sales[0]["sales_amount"]), ("1", "30.00"))
            self.assertEqual(len(demand), 1)
            self.assertEqual(demand[0]["quantity_sold"], "3")
            validation = json.loads((output / "validation_report.json").read_text())
            self.assertEqual(validation["status"], "PASS")

    def test_quarantine_rows_include_batch_run_and_rule_lineage(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config_path = root / "config.json"
            config_path.write_text(json.dumps(self_config()))
            os.chmod(config_path, 0o600)
            files = {
                "products_materials": [["1", "Glass", "", "10.00", "2", "active", "2026-01-01 09:00:00"]],
                "orders": [["1", "", "2026-01-05", "mystery", "10.00"]],
            }
            handover = self._make_handover(root, "bad-row", "RUN-QUARANTINE", "full_snapshot", files)
            output = root / "output"
            result = self._run_transformation(handover, output, config_path, root / "state")
            self.assertEqual(result["status"], "MANUAL REVIEW")
            self.assertFalse((output / "handover_ready.json").exists())
            profile = json.loads((output / "profile_report.json").read_text())
            unknown_status = next(item for item in profile["findings"] if item["issue_id"] == "P-08")
            self.assertEqual((unknown_status["affected_count"], unknown_status["total_records"], unknown_status["affected_percent"]),
                             (1, 1, 100.0))
            self.assertNotIn("mystery", json.dumps(profile))
            with (output / "quarantine.csv").open(newline="") as source:
                rows = list(csv.DictReader(source))
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["run_id"], result["run_id"])
            self.assertEqual(rows[0]["parent_run_id"], "RUN-QUARANTINE")
            self.assertEqual(rows[0]["batch_id"], "RUN-QUARANTINE")
            self.assertEqual(rows[0]["rule_id"], "C-07")
            self.assertTrue(rows[0]["rejected_at"])
            validation = json.loads((output / "validation_report.json").read_text())
            self.assertEqual(validation["status"], "WARNING")
            self.assertEqual(next(c for c in validation["checks"] if c["check_id"] == "V-09")["result"], "PASS")
            self.assertEqual(next(c for c in validation["checks"] if c["check_id"] == "V-10")["result"], "FAIL")

    def test_critical_validation_failure_publishes_fail_report_without_ready_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            handover = self._make_handover(
                root, "critical-validation-failure", "RUN-CRITICAL-VALIDATION", "full_snapshot",
                {"products_materials": [["1", "Glass", "", "10.00", "2", "active", "2026-01-01 09:00:00"]]},
            )
            config_path = root / "config.json"
            config_path.write_text(json.dumps(self_config()))
            os.chmod(config_path, 0o600)
            validate = _validate_outputs

            def with_critical_failure(outputs, stats):
                checks = validate(outputs, stats)
                checks.append({"check_id": "V-TEST-CRITICAL", "result": "FAIL", "severity": "CRITICAL",
                               "affected_count": 1})
                return checks

            output, state_dir = root / "output", root / "state"
            with patch("smartstock_pipeline.transform._validate_outputs", side_effect=with_critical_failure):
                result = self._run_transformation(handover, output, config_path, state_dir)

            self.assertEqual(result["status"], "REJECTED")
            validation_report = json.loads((output / "validation_report.json").read_text())
            self.assertEqual(validation_report["status"], "FAIL")
            self.assertTrue(any(item["check_id"] == "V-TEST-CRITICAL" and item["result"] == "FAIL"
                                for item in validation_report["checks"]))
            run_manifest = json.loads((output / "manifest.json").read_text())
            self.assertEqual(run_manifest["error_code"], "CRITICAL_VALIDATION_FAILURE")
            self.assertIn("V-TEST-CRITICAL", run_manifest["error_message"])
            self.assertEqual(validation_report["failure_reasons"][0]["code"], "CRITICAL_VALIDATION_FAILURE")
            self.assertFalse((output / "handover_ready.json").exists())
            self.assertFalse((state_dir / "reference_state.json").exists())


def self_config():
    return {"reporting_timezone": "Asia/Manila", "source_timezone": "Asia/Manila",
            "order_status_map": {"delivered": "DELIVERED"}, "eligible_sales_statuses": ["DELIVERED"],
            "movement_type_map": {}}


def stat_mode(path):
    return path.stat().st_mode & 0o777


if __name__ == "__main__":
    unittest.main()
