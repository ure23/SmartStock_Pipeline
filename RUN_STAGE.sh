#!/usr/bin/env bash
set -euo pipefail
umask 077

BUNDLE_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SAMPLE_ROOT="$BUNDLE_ROOT/sample_datasets"
STAGE="${1:-}"
export PYTHONPATH="$BUNDLE_ROOT${PYTHONPATH:+:$PYTHONPATH}"

usage() {
  cat <<'EOF'
Usage: bash RUN_STAGE.sh <stage> [stage2-handover-path]

Stages:
  stage1-success   Validate the valid Stage 1 CSV fixture (expected PASS).
  stage1-failed    Validate the invalid Stage 1 CSV fixture (expected exit 1).
  stage2-transform Run the actual Stage 2 transformer on the valid handover.
  stage3-preflight Check a Stage 2 handover's files/manifest/checksums; no DB.
EOF
}

if [[ -z "$STAGE" || "$STAGE" == "-h" || "$STAGE" == "--help" ]]; then
  usage
  exit 0
fi

RUN_OUTPUTS="$SAMPLE_ROOT/run_outputs"
mkdir -p "$RUN_OUTPUTS"
chmod 700 "$RUN_OUTPUTS"

new_run_dir() {
  local label="$1"
  mktemp -d "$RUN_OUTPUTS/${label}.XXXXXX"
}

validate_csv_bundle() {
  local bundle="$1"
  python -m smartstock_pipeline.validate_contract \
    --products-materials "$bundle/products_materials.csv" \
    --inventory "$bundle/inventory.csv" \
    --orders "$bundle/orders.csv" \
    --order-items "$bundle/order_items.csv" \
    --stock-movements "$bundle/stock_movements.csv" \
    --csv-only
}

ensure_success_fixture_permissions() {
  chmod 700 "$SAMPLE_ROOT/success/stage1_input" "$SAMPLE_ROOT/success/stage1_logs"
  chmod 600 "$SAMPLE_ROOT"/success/stage1_input/* "$SAMPLE_ROOT"/success/stage1_logs/* "$SAMPLE_ROOT/success/transform_config.json"
}

case "$STAGE" in
  stage1-success)
    run_dir="$(new_run_dir stage1-success)"
    mkdir -m 700 "$run_dir/logs"
    export SMARTSTOCK_LOG_DIR="$run_dir/logs"
    cd "$SAMPLE_ROOT"
    ensure_success_fixture_permissions
    echo "Stage 1 CSV-only validation; no database extraction is performed."
    validate_csv_bundle "success/stage1_input"
    echo "Run logs: $run_dir/logs"
    ;;

  stage1-failed)
    run_dir="$(new_run_dir stage1-failed)"
    mkdir -m 700 "$run_dir/logs"
    export SMARTSTOCK_LOG_DIR="$run_dir/logs"
    cd "$SAMPLE_ROOT"
    set +e
    validate_csv_bundle "failed/stage1_input"
    status=$?
    set -e
    echo "Run logs: $run_dir/logs"
    if [[ "$status" -eq 0 ]]; then
      echo "ERROR: the intentionally invalid fixture unexpectedly passed." >&2
      exit 2
    fi
    echo "Expected ETL validation failure (exit $status)."
    exit "$status"
    ;;

  stage2-transform)
    run_dir="$(new_run_dir stage2-transform)"
    cd "$SAMPLE_ROOT"
    ensure_success_fixture_permissions
    python -m smartstock_pipeline.transform \
      --input-dir success/stage1_input \
      --output-dir "$run_dir/output" \
      --config success/transform_config.json \
      --state-dir "$run_dir/state" \
      --log-dir "$run_dir/logs"
    python -c 'import sys; from pathlib import Path; from smartstock_pipeline.load_pipeline import validate_handover; m, p, c, _ = validate_handover(Path(sys.argv[1])); assert m["status"] == "SUCCESS" and m["stage2_acceptance_status"] == "APPROVED"; assert len(p) == 9 and set(c.values()) == {20}; print(f"Stage 2 handover PASS: {len(p)} datasets, 20 rows each")' "$run_dir/output"
    echo "Stage 2 output: $run_dir/output"
    echo "Run state/logs: $run_dir/state and $run_dir/logs"
    ;;

  stage3-preflight)
    input_path="${2:-success/stage2_dashboard_import_rerun}"
    cd "$SAMPLE_ROOT"
    python -c 'import sys; from pathlib import Path; from smartstock_pipeline.load_pipeline import validate_handover; m, p, c, _ = validate_handover(Path(sys.argv[1])); assert m["status"] == "SUCCESS" and m["stage2_acceptance_status"] == "APPROVED"; print(f"Stage 3 handover preflight PASS: {len(p)} datasets; row counts={c}"); print("No PostgreSQL connection or write was performed.")' "$input_path"
    ;;

  *)
    usage >&2
    echo "Unknown stage: $STAGE" >&2
    exit 2
    ;;
esac
