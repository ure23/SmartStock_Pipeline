from __future__ import annotations

import importlib
import unittest
from pathlib import Path
from unittest.mock import call, patch

import psycopg

from smartstock_pipeline.db import DatabaseConfig, DatabaseConnectionError
from smartstock_pipeline.load_pipeline import LoadError, load_pipeline


class LoadRetryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.config = DatabaseConfig("127.0.0.1", 15432, "synthetic", "loader", "unused")
        self.module = importlib.import_module("smartstock_pipeline.load_pipeline")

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
            self.assertEqual(load_pipeline(Path("unused"), config=self.config), result)

        self.assertEqual(attempt.call_count, 3)
        self.assertEqual(sleep.call_args_list, [call(300), call(600)])
        self.assertTrue(all(item.kwargs["config"] is self.config for item in attempt.call_args_list))

    def test_does_not_retry_validation_or_data_errors(self) -> None:
        with (
            patch.object(self.module, "_load_pipeline_attempt", side_effect=LoadError("invalid input")) as attempt,
            patch.object(self.module.time, "sleep") as sleep,
        ):
            with self.assertRaisesRegex(LoadError, "invalid input"):
                load_pipeline(Path("unused"), config=self.config)

        attempt.assert_called_once_with(Path("unused"), config=self.config)
        sleep.assert_not_called()

    def test_retries_transient_lock_sqlstate(self) -> None:
        result = {"status": "SUCCESS"}
        with (
            patch.object(
                self.module,
                "_load_pipeline_attempt",
                side_effect=[psycopg.errors.DeadlockDetected("synthetic lock failure"), result],
            ) as attempt,
            patch.object(self.module.time, "sleep") as sleep,
        ):
            self.assertEqual(load_pipeline(Path("unused"), config=self.config), result)

        self.assertEqual(attempt.call_count, 2)
        sleep.assert_called_once_with(300)

    def test_does_not_retry_permanent_database_constraint_errors(self) -> None:
        failure = psycopg.errors.UniqueViolation("synthetic constraint failure")
        with (
            patch.object(self.module, "_load_pipeline_attempt", side_effect=failure) as attempt,
            patch.object(self.module.time, "sleep") as sleep,
        ):
            with self.assertRaises(psycopg.errors.UniqueViolation):
                load_pipeline(Path("unused"), config=self.config)

        attempt.assert_called_once_with(Path("unused"), config=self.config)
        sleep.assert_not_called()

    def test_stops_after_initial_attempt_and_two_retryable_failures(self) -> None:
        failure = DatabaseConnectionError("temporary connection failure")
        with (
            patch.object(self.module, "_load_pipeline_attempt", side_effect=failure) as attempt,
            patch.object(self.module.time, "sleep") as sleep,
        ):
            with self.assertRaises(DatabaseConnectionError):
                load_pipeline(Path("unused"), config=self.config)

        self.assertEqual(attempt.call_count, 3)
        self.assertEqual(sleep.call_args_list, [call(300), call(600)])


if __name__ == "__main__":
    unittest.main()
