# SmartStock ETL sample datasets

These fixtures are synthetic and use the Pipeline's actual Stage 1 CSV contracts. The success and failed **Stage 1 input bundles have identical five-file schemas and 20 data rows per file**.

## Success bundle

- `success/stage1_input/`: valid `full_snapshot` handover with matching synthetic run log, approval record, and ready marker.
- `success/stage2_dashboard_import_rerun/`: produced by the repository's real Stage 2 transformer. It contains the nine transformed CSVs, with 20 rows in each, plus the Stage 2 manifest/acceptance/ready marker. **Select this folder in the Pipeline HTML dashboard** to inspect it.
- `success/transform_config.json`: explicit synthetic status, movement, and timezone mappings used for the run.

Verified here:

- Stage 1 `validate_contract --csv-only`: **PASS**, 20 rows per source table.
- Stage 2 transformer: **APPROVED**, 0 rejected of 100 source rows; 20 rows in each of the nine outputs.
- Stage 3 handover preflight (`validate_handover`): **PASS**, all nine files, headers, row counts, and checksums match. No PostgreSQL load was performed.

## Failed bundle

`failed/stage1_input/` has the same five CSV headers and row counts as the success input, but contains the errors listed in `failed/INJECTED-ERRORS.md`. Running the Stage 1 CSV-only validator returns exit code 1 and reports the wrong numeric value, duplicate key, invalid date, and wrong integer type. Stage 1 correctly stops this bundle before transformation.

## Run the checks

Extract the ZIP, use the SmartStock Pipeline virtual environment, and run from the extracted bundle root. Set `PYTHONPATH` to the Pipeline repository root so Python can import the project:

```sh
export PYTHONPATH=/path/to/SmartStock_Pipeline
export SMARTSTOCK_LOG_DIR="$PWD/validation-logs"

python -m smartstock_pipeline.validate_contract \
  --products-materials success/stage1_input/products_materials.csv \
  --inventory success/stage1_input/inventory.csv \
  --orders success/stage1_input/orders.csv \
  --order-items success/stage1_input/order_items.csv \
  --stock-movements success/stage1_input/stock_movements.csv \
  --csv-only
```

Run the same command with paths under `failed/stage1_input/` to see the expected validation failure. To re-run Stage 2 on the success handover, use new output/state/log directories:

```sh
python -m smartstock_pipeline.transform \
  --input-dir success/stage1_input \
  --output-dir success/stage2_rerun \
  --config success/transform_config.json \
  --state-dir success/state_rerun \
  --log-dir success/stage2_logs_rerun
```

The failed Stage 1 input is not a dashboard import: the dashboard accepts transformed Stage 2 outputs. The sample files contain no source or customer data. They are for validation and local dashboard testing only; the generated bundle was not loaded into a database.
