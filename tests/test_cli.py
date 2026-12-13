from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from smartstock_pipeline import cli


class PipelineCliTests(unittest.TestCase):
    def _write_handover(self, directory: Path, *, status: str = "APPROVED", marker_run_id: str = "RUN-1") -> None:
        directory.mkdir(mode=0o700)
        records = {
            "extraction_metadata.json": {
                "pipeline_run_id": "RUN-1", "acceptance_status": status,
                "validation_result": "PASS", "log_ref": "run-log.json",
            },
            "acceptance.json": {
                "pipeline_run_id": "RUN-1", "acceptance_status": status,
                "validation_result": "PASS", "log_ref": "run-log.json",
            },
            "handover_ready.json": {
                "pipeline_run_id": marker_run_id, "acceptance_status": "APPROVED",
                "handover_status": "APPROVED",
            },
        }
        for name, record in records.items():
            path = directory / name
            path.write_text(json.dumps(record), encoding="utf-8")
            path.chmod(0o600)

    def test_run_transforms_only_after_matching_approved_handover(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            handover = root / "stage1"
            transformed = root / "stage2"

            def extract(_output_dir):
                self._write_handover(handover)
                return {"products_materials": 1}

            transformation_result = {
                "status": "APPROVED", "run_id": "T-1", "parent_run_id": "RUN-1",
                "output_dir": str(transformed), "rejected_count": 0, "input_count": 1,
            }
            with patch.object(cli.run_pipeline, "run_pipeline", side_effect=extract) as extract_mock, \
                    patch.object(cli.transform, "run_transformation", return_value=transformation_result) as transform_mock:
                result = cli.main([
                    "run", "--mode", "full-snapshot", "--output-dir", str(handover),
                    "--transform-output-dir", str(transformed), "--config", "/private/config.json",
                    "--state-dir", "/private/state", "--transform-log-dir", "/private/transform-logs",
                ])

            self.assertEqual(result, 0)
            extract_mock.assert_called_once_with(handover)
            transform_mock.assert_called_once_with(
                str(handover), str(transformed), "/private/config.json", "/private/state",
                log_dir="/private/transform-logs",
            )

    def test_manual_review_holds_pipeline_without_running_transform(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            handover = Path(temp) / "stage1"

            def extract(_output_dir):
                self._write_handover(handover, status="MANUAL REVIEW")
                return {"products_materials": 1}

            with patch.object(cli.run_pipeline, "run_pipeline", side_effect=extract), \
                    patch.object(cli.transform, "run_transformation") as transform_mock:
                result = cli.main([
                    "run", "--mode", "full-snapshot", "--output-dir", str(handover),
                    "--transform-output-dir", str(Path(temp) / "stage2"), "--config", "/private/config.json",
                    "--state-dir", "/private/state", "--transform-log-dir", "/private/transform-logs",
                ])

            self.assertEqual(result, 2)
            transform_mock.assert_not_called()

    def test_mismatched_marker_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            handover = Path(temp) / "stage1"
            self._write_handover(handover, marker_run_id="RUN-OTHER")
            self.assertFalse(cli._approved_handover(handover))

    def test_handover_with_permissive_directory_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            handover = Path(temp) / "stage1"
            self._write_handover(handover)
            handover.chmod(0o755)
            with self.assertRaisesRegex(ValueError, "permissions are not private"):
                cli._approved_handover(handover)

    def test_incremental_extract_uses_published_output_directory(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            handover = Path(temp) / "batch"
            self._write_handover(handover)
            with patch.object(cli.incremental_pipeline, "run_incremental_pipeline", return_value={
                "acceptance_status": "APPROVED", "output_dir": str(handover),
            }) as extractor:
                result, returned_dir = cli._extract("incremental", str(Path(temp) / "requested"))
            self.assertEqual(result, 0)
            self.assertEqual(returned_dir, handover)
            extractor.assert_called_once()

    def test_transform_subcommand_passes_arguments_through(self) -> None:
        result_payload = {
            "status": "APPROVED", "run_id": "T-1", "parent_run_id": "RUN-1",
            "output_dir": "/private/output", "rejected_count": 0, "input_count": 10,
        }
        with patch.object(cli.transform, "run_transformation", return_value=result_payload) as runner:
            result = cli.main([
                "transform", "--input-dir", "/private/input", "--output-dir", "/private/output",
                "--config", "/private/config.json", "--state-dir", "/private/state",
                "--log-dir", "/private/transform-logs",
            ])
        self.assertEqual(result, 0)
        runner.assert_called_once_with(
            "/private/input", "/private/output", "/private/config.json", "/private/state",
            log_dir="/private/transform-logs",
        )


if __name__ == "__main__":
    unittest.main()
