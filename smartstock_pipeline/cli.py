"""Unified command-line interface for SmartStock extraction and transformation."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Sequence

from smartstock_pipeline import incremental_pipeline, run_pipeline, transform
from smartstock_pipeline.acceptance import APPROVED, HANDOVER_MARKER
from smartstock_pipeline.run_metadata import safe_error_summary


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="smartstock-pipeline",
        description="Run SmartStock Stage 1 extraction, Stage 2 transformation, or both.",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    extract = commands.add_parser("extract", help="Create and validate a Stage 1 handover batch")
    _add_extraction_arguments(extract)

    transform_parser = commands.add_parser(
        "transform", help="Transform an already-approved Stage 1 handover package"
    )
    _add_transformation_arguments(transform_parser, input_option="--input-dir", output_option="--output-dir")

    run = commands.add_parser(
        "run", help="Extract, then transform only if Stage 1 publishes an approved handover"
    )
    _add_extraction_arguments(run)
    run.add_argument("--transform-output-dir", required=True, help="New Stage 2 output directory")
    run.add_argument("--config", required=True, help="Owner-only Stage 2 business-configuration JSON")
    run.add_argument("--state-dir", required=True, help="Private persistent Stage 2 reference-state directory")
    run.add_argument("--transform-log-dir", required=True, help="Owner-only Stage 2 per-run log directory")
    return parser


def _add_extraction_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--mode",
        required=True,
        choices=("incremental", "full-snapshot"),
        help="Stage 1 extraction mode; incremental uses the database-backed hash state.",
    )
    parser.add_argument(
        "--output-dir",
        required=True,
        help="New private Stage 1 batch directory; existing directories are never overwritten.",
    )


def _add_transformation_arguments(
    parser: argparse.ArgumentParser,
    *,
    input_option: str,
    output_option: str,
) -> None:
    parser.add_argument(input_option, required=True, help="Approved Stage 1 handover package")
    parser.add_argument(output_option, required=True, help="New private Stage 2 output directory")
    parser.add_argument("--config", required=True, help="Owner-only Stage 2 business-configuration JSON")
    parser.add_argument("--state-dir", required=True, help="Private persistent Stage 2 reference-state directory")
    parser.add_argument("--log-dir", required=True, help="Owner-only Stage 2 per-run log directory")


def _read_json(path: Path) -> dict:
    if path.is_symlink() or not path.is_file():
        raise ValueError("Stage 1 handover record is missing or unsafe")
    info = path.stat()
    if info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("Stage 1 handover record permissions are not private")
    with path.open("r", encoding="utf-8") as source:
        result = json.load(source)
    if not isinstance(result, dict):
        raise ValueError("Stage 1 handover record has an invalid format")
    return result


def _approved_handover(batch_dir: str | Path) -> bool:
    """Check that Stage 1 records and ready marker agree before Stage 2 starts."""
    directory = Path(batch_dir).expanduser()
    if directory.is_symlink() or not directory.is_dir():
        return False
    directory_info = directory.stat()
    if directory_info.st_uid != os.getuid() or directory_info.st_mode & 0o077:
        raise ValueError("Stage 1 handover directory permissions are not private")
    manifest = _read_json(directory / "extraction_metadata.json")
    acceptance = _read_json(directory / "acceptance.json")
    marker = _read_json(directory / HANDOVER_MARKER)
    run_id = manifest.get("pipeline_run_id")
    return bool(
        run_id
        and manifest.get("validation_result") == "PASS"
        and manifest.get("acceptance_status") == APPROVED
        and acceptance.get("acceptance_status") == APPROVED
        and acceptance.get("validation_result") == "PASS"
        and acceptance.get("pipeline_run_id") == run_id
        and marker.get("acceptance_status") == APPROVED
        and marker.get("handover_status") == APPROVED
        and marker.get("pipeline_run_id") == run_id
        and acceptance.get("log_ref") == manifest.get("log_ref")
    )


def _extract(mode: str, output_dir: str) -> tuple[int, Path]:
    destination = Path(output_dir).expanduser()
    if mode == "incremental":
        result = incremental_pipeline.run_incremental_pipeline(destination)
        status = result.get("acceptance_status")
        destination = Path(str(result.get("output_dir", destination))).expanduser()
    else:
        run_pipeline.run_pipeline(destination)
        status = _read_json(destination / "acceptance.json").get("acceptance_status")

    if status != APPROVED:
        print(
            f"Stage 1 finished with {status or 'UNKNOWN'}; batch is held and Stage 2 was not run.",
            file=sys.stderr,
        )
        return 2, destination
    if not _approved_handover(destination):
        print("Stage 1 reported approval but its handover records do not agree; Stage 2 was not run.", file=sys.stderr)
        return 1, destination
    print(f"Stage 1 approved handover: {destination}")
    return 0, destination


def _transform(input_dir: str, output_dir: str, config: str, state_dir: str, log_dir: str) -> int:
    result = transform.run_transformation(input_dir, output_dir, config, state_dir, log_dir=log_dir)
    print(
        f"Stage 2 {result['status']}: run={result['run_id']} "
        f"parent={result['parent_run_id']} output={result['output_dir']} "
        f"rejected={result['rejected_count']}/{result['input_count']}"
    )
    return 0 if result["status"] == APPROVED else 2


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "extract":
            exit_code, _ = _extract(args.mode, args.output_dir)
            return exit_code
        if args.command == "transform":
            return _transform(args.input_dir, args.output_dir, args.config, args.state_dir, args.log_dir)

        exit_code, handover_dir = _extract(args.mode, args.output_dir)
        if exit_code != 0:
            return exit_code
        return _transform(
            str(handover_dir),
            args.transform_output_dir,
            args.config,
            args.state_dir,
            args.transform_log_dir,
        )
    except Exception as exc:
        print(f"SmartStock pipeline failed: {safe_error_summary(exc)}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
