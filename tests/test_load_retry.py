# Author: Kim Eduard Saludes (project owner; original suite tracked in Git history)
# Additional test changes: Codie (AI assistant), 2026-12-13
# Date: 2026-12-13
# Test Suite: Stage 3 Load Retry
# Description: Verify retry classification, backoff, and private attempt logs.

from __future__ import annotations

import importlib
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call, patch

import psycopg

from smartstock_pipeline.db import DatabaseConfig, DatabaseConnectionError
from smartstock_pipeline.load_pipeline import LoadError, load_pipeline


class LoadRetryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.config = DatabaseConfig("127.0.0.1", 15432, "synthetic", "loader", "unused")
        self.module = importlib.import_module("smartstock_pipeline.load_pipeline")
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.input_dir = self.root / "handover"
        self.input_dir.mkdir()
        self.counts = {dataset.name: 0 for dataset in self.module.DATASETS}
        self.manifest = {"batch_id": "BATCH-test", "run_id": "TRF-test"}

    def call_loader(self, *, minimum_free_bytes: int = 1):
        return load_pipeline(
            self.input_dir,
            config=self.config,
            storage_check_paths=[self.root],
            minimum_free_bytes=minimum_free_bytes,
            log_dir=self.root / "logs",
        )

    def mock_sleep(self):
        sleep = Mock()
        clock = SimpleNamespace(monotonic=self.module.time.monotonic, sleep=sleep)
        return patch.object(self.module, "time", clock), sleep

    def mock_handover_validation(self):
        return patch.object(
            self.module,
            "validate_handover",
            return_value=(self.manifest, {}, self.counts, "a" * 64),
        )

    def test_retries_transient_database_failures_twice_with_documented_backoff(self) -> None:
        result = {"status": "SUCCESS", "run_id": "LOAD-final"}
        with (
            patch.object(
                self.module,
                "_load_pipeline_attempt",
                side_effect=[
                    DatabaseConnectionError("temporary connection failure"),
                    psycopg.OperationalError("temporary database failure"),
                    result,
                ],
            ) as attempt,
            patch.object(self.module.time, "sleep") as sleep,
        ):
            with self.mock_handover_validation():
                actual = self.call_loader()

        self.assertEqual(attempt.call_count, 3)
        self.assertEqual(sleep.call_args_list, [call(300), call(600)])
        self.assertTrue(all(item.kwargs["config"] is self.config for item in attempt.call_args_list))
        self.assertEqual(actual["status"], "SUCCESS")
        self.assertTrue(Path(actual["log_path"]).is_file())
        record = json.loads(Path(actual["log_path"]).read_text(encoding="utf-8"))
        self.assertEqual(record["run_id"], Path(actual["log_path"]).stem)
        self.assertEqual(record["batch_id"], "BATCH-test")
        self.assertEqual(record["target_database"], "synthetic")
        self.assertEqual(record["status"], "SUCCESS")
        self.assertTrue(record["code_version"])
        self.assertIsNotNone(record["started_at"])
        self.assertIsNotNone(record["ended_at"])
        self.assertIn("fact_order_item", record["table_counts"])
        self.assertEqual(record["storage_check"]["result"], "PASS")

    def test_does_not_retry_validation_or_data_errors(self) -> None:
        with (
            patch.object(self.module, "_load_pipeline_attempt", side_effect=LoadError("invalid input")) as attempt,
            patch.object(self.module.time, "sleep") as sleep,
        ):
            with self.mock_handover_validation():
                with self.assertRaisesRegex(LoadError, "invalid input"):
                    self.call_loader()

        attempt.assert_called_once()
        sleep.assert_not_called()

    def test_retries_transient_lock_sqlstate(self) -> None:
        result = {"status": "SUCCESS"}
        sleep_patch, sleep = self.mock_sleep()
        with (
            patch.object(
                self.module,
                "_load_pipeline_attempt",
                side_effect=[psycopg.errors.DeadlockDetected("synthetic lock failure"), result],
            ) as attempt,
            sleep_patch,
        ):
            with self.mock_handover_validation():
                actual = self.call_loader()

        self.assertEqual(attempt.call_count, 2)
        sleep.assert_called_once_with(300)
        self.assertEqual(actual["status"], "SUCCESS")

    def test_does_not_retry_permanent_database_constraint_errors(self) -> None:
        failure = psycopg.errors.UniqueViolation("synthetic constraint failure")
        with (
            patch.object(self.module, "_load_pipeline_attempt", side_effect=failure) as attempt,
            patch.object(self.module.time, "sleep") as sleep,
        ):
            with self.mock_handover_validation():
                with self.assertRaises(psycopg.errors.UniqueViolation):
                    self.call_loader()

        attempt.assert_called_once()
        sleep.assert_not_called()

    def test_stops_after_initial_attempt_and_two_retryable_failures(self) -> None:
        failure = DatabaseConnectionError("temporary connection failure")
        with (
            patch.object(self.module, "_load_pipeline_attempt", side_effect=failure) as attempt,
            patch.object(self.module.time, "sleep") as sleep,
        ):
            with self.mock_handover_validation():
                with self.assertRaises(DatabaseConnectionError):
                    self.call_loader()

        self.assertEqual(attempt.call_count, 3)
        self.assertEqual(sleep.call_args_list, [call(300), call(600)])
        records = [
            json.loads(path.read_text(encoding="utf-8"))
            for path in (self.root / "logs").glob("*.json")
        ]
        self.assertEqual(len(records), 3)
        self.assertTrue(all(record["status"] == "FAILED" for record in records))
        self.assertTrue(all(record["error_code"] == "DatabaseConnectionError" for record in records))

    def test_storage_preflight_failure_is_logged_before_any_database_attempt(self) -> None:
        with self.mock_handover_validation(), patch.object(self.module, "_load_pipeline_attempt") as attempt:
            with self.assertRaisesRegex(LoadError, "positive minimum-free-bytes"):
                self.call_loader(minimum_free_bytes=0)

        attempt.assert_not_called()
        log_files = list((self.root / "logs").glob("*.json"))
        self.assertEqual(len(log_files), 1)
        record = json.loads(log_files[0].read_text(encoding="utf-8"))
        self.assertEqual(record["status"], "FAILED")
        self.assertEqual(record["error_code"], "LoadError")
        self.assertEqual(record["batch_id"], "BATCH-test")
        self.assertEqual(record["storage_check"]["check_id"], "L-PRE-07")
        self.assertEqual(record["storage_check"]["result"], "FAIL")

    def test_insufficient_storage_is_measured_and_logged_without_connecting(self) -> None:
        with (
            self.mock_handover_validation(),
            patch.object(self.module, "_load_pipeline_attempt") as attempt,
            patch.object(self.module.shutil, "disk_usage", return_value=SimpleNamespace(free=0)),
        ):
            with self.assertRaisesRegex(LoadError, "below the operator-approved reserve"):
                self.call_loader(minimum_free_bytes=1)

        attempt.assert_not_called()
        log_files = list((self.root / "logs").glob("*.json"))
        self.assertEqual(len(log_files), 1)
        record = json.loads(log_files[0].read_text(encoding="utf-8"))
        failure = record["storage_check"]
        self.assertEqual(failure["result"], "FAIL")
        self.assertEqual(failure["filesystems"][-1]["available_bytes"], 0)
        self.assertEqual(failure["filesystems"][-1]["required_free_bytes"], 1)

    def test_retry_attempts_have_distinct_audit_run_ids(self) -> None:
        with (
            self.mock_handover_validation(),
            patch.object(
                self.module,
                "_load_pipeline_attempt",
                side_effect=[DatabaseConnectionError("temporary"), {"status": "SUCCESS"}],
            ) as attempt,
            patch.object(self.module.time, "sleep"),
        ):
            self.call_loader()

        run_ids = [item.kwargs["run_id"] for item in attempt.call_args_list]
        self.assertEqual(len(run_ids), 2)
        self.assertEqual(len(set(run_ids)), 2)


if __name__ == "__main__":
    unittest.main()
