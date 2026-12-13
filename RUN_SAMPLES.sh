#!/usr/bin/env bash
set -euo pipefail
umask 077

BUNDLE_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SAMPLE_ROOT="$BUNDLE_ROOT/sample_datasets"
WORK_DIR="$(mktemp -d "$SAMPLE_ROOT/.sample-run.XXXXXX")"
trap 'rm -rf -- "$WORK_DIR"' EXIT
chmod 700 "$SAMPLE_ROOT/success/stage1_input" "$SAMPLE_ROOT/success/stage1_logs"
chmod 600 "$SAMPLE_ROOT"/success/stage1_input/* "$SAMPLE_ROOT"/success/stage1_logs/* "$SAMPLE_ROOT/success/transform_config.json"
mkdir -m 700 "$WORK_DIR/validation-logs"
export PYTHONPATH="$BUNDLE_ROOT${PYTHONPATH:+:$PYTHONPATH}"
export SMARTSTOCK_LOG_DIR="$WORK_DIR/validation-logs"

cd "$SAMPLE_ROOT"

printf '\n[1/4] Validate the successful Stage 1 fixture (CSV-only; no database)\n'
python -m smartstock_pipeline.validate_contract \
  --products-materials success/stage1_input/products_materials.csv \
  --inventory success/stage1_input/inventory.csv \
  --orders success/stage1_input/orders.csv \
  --order-items success/stage1_input/order_items.csv \
  --stock-movements success/stage1_input/stock_movements.csv \
  --csv-only

printf '\n[2/4] Confirm the failed fixture is rejected for the intended errors\n'
if python -m smartstock_pipeline.validate_contract \
  --products-materials failed/stage1_input/products_materials.csv \
  --inventory failed/stage1_input/inventory.csv \
  --orders failed/stage1_input/orders.csv \
  --order-items failed/stage1_input/order_items.csv \
  --stock-movements failed/stage1_input/stock_movements.csv \
  --csv-only >"$WORK_DIR/failed-validation.txt" 2>&1; then
  cat "$WORK_DIR/failed-validation.txt"
  echo "ERROR: The intentionally invalid fixture unexpectedly passed." >&2
  exit 1
fi
cat "$WORK_DIR/failed-validation.txt"
grep -Fq 'products_materials: row 7 has an invalid numeric value in unit_price' "$WORK_DIR/failed-validation.txt"
grep -Fq 'products_materials: row 21 has a duplicate primary key' "$WORK_DIR/failed-validation.txt"
grep -Fq 'orders: row 9 has an invalid date value in order_date' "$WORK_DIR/failed-validation.txt"
grep -Fq 'stock_movements: row 5 has an invalid integer value in quantity' "$WORK_DIR/failed-validation.txt"

printf '\n[3/4] Transform the valid fixture through the real Stage 2 CLI\n'
python -m smartstock_pipeline.transform \
  --input-dir success/stage1_input \
  --output-dir "$WORK_DIR/stage2-output" \
  --config success/transform_config.json \
  --state-dir "$WORK_DIR/stage2-state" \
  --log-dir "$WORK_DIR/stage2-logs"

printf '\n[4/4] Verify both Stage 2 handovers without connecting to PostgreSQL\n'
python -c 'import sys; from pathlib import Path; from smartstock_pipeline.load_pipeline import validate_handover; m, p, c, _ = validate_handover(Path(sys.argv[1])); assert m["status"] == "SUCCESS" and m["stage2_acceptance_status"] == "APPROVED"; assert len(p) == 9 and set(c.values()) == {20}; print(f"Stage 3 handover preflight PASS: {len(p)} datasets, 20 rows each")' "$WORK_DIR/stage2-output"
python -c 'import sys; from pathlib import Path; from smartstock_pipeline.load_pipeline import validate_handover; m, p, c, _ = validate_handover(Path(sys.argv[1])); assert m["status"] == "SUCCESS" and m["stage2_acceptance_status"] == "APPROVED"; assert len(p) == 9 and set(c.values()) == {20}; print(f"Dashboard import package PASS: {len(p)} datasets, 20 rows each")' "success/stage2_dashboard_import_rerun"

printf '\nALL SAMPLE CHECKS PASSED. No PostgreSQL connection or write was used.\n'
