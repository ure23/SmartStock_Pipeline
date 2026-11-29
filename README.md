# SmartStock Pipeline — Stage 1 Extraction

This repository implements the SmartStock Stage 1 extraction helpers, workbook adapters, five-table CSV exporters, contract validation, run metadata, a manual full-snapshot batch runner, and a daily content-hash incremental runner. The incremental runner reads a repeatable-read snapshot, emits only new/changed rows plus deletion tombstones, advances its database watermark only after validation/publication, and marks a batch ready for handover only after its run log succeeds. The daily schedule is configured separately; Stage 2 must consume only batches with a `handover_ready.json` marker.

## PostgreSQL connection setup

Install the Python dependency in a virtual environment:

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
```

Copy `.env.example` to `.env` and set the application connection values plus a separate random `POSTGRES_ADMIN_PASSWORD` for Compose. Never commit `.env`; it is ignored by Git. Manual extraction helpers read `SMARTSTOCK_DB_HOST`, `SMARTSTOCK_DB_PORT`, `SMARTSTOCK_DB_NAME`, `SMARTSTOCK_DB_USER`, `SMARTSTOCK_DB_PASSWORD`, and optional `SMARTSTOCK_DB_CONNECT_TIMEOUT` from the environment. The daily `scheduled_runner` loads only those `SMARTSTOCK_DB_*` values from the repository `.env`, and requires that file to be owned by the current user and inaccessible to group/others. Keep `POSTGRES_ADMIN_PASSWORD` confined to the local Compose invocation; the pipeline worker ignores it.

SmartStock Pipeline runs PostgreSQL as its own Compose project and persistent volume, separate from SmartStock Capstone. The database is published only on host loopback at `127.0.0.1:${SMARTSTOCK_DB_PORT}` (default `15432`). Start/manage only the Pipeline database with `docker compose -p smartstock-pipeline --env-file .env -f docker-compose.database.yml ...`; do not attach it to the Capstone Compose project or volume. Keep both the application and PostgreSQL administrator credentials in the ignored, mode-restricted `.env` file.

To check connectivity from a process with the variables loaded:

```sh
python -c 'from smartstock_pipeline.db import check_connection; print(check_connection())'
```

The probe issues only `SELECT 1`. Configuration errors identify missing variable names; connection errors do not include driver diagnostics or credentials.

The development database `smartstock_pipeline` belongs to the dedicated SmartStock Pipeline PostgreSQL service and volume. It is not hosted by the SmartStock Capstone PostgreSQL container or volume. The application login is separate from the PostgreSQL administrator login. The five canonical extraction tables are defined in `db/schema.sql`; raw workbook data that does not map losslessly to that contract is kept in the separate `workbook_import` staging schema. Do not move staged records into canonical tables without an approved mapping. Apply the canonical schema with `psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f db/schema.sql` after setting a suitable `DATABASE_URL` through the environment.

## Product/material extraction

Run the first-stage product/material extraction after loading the database environment variables:

```sh
python -m smartstock_pipeline.extract_products_materials --output /path/to/products_materials.csv
```

The command exports only `product_id`, `product_name`, `category`, `unit_price`, `reorder_level`, `status`, and `updated_at`, in that order, sorted by `product_id`. It verifies the required source columns, preserves source values without transformations, and writes the completed UTF-8 CSV atomically. A table with no rows produces a CSV containing the documented header and zero data rows; it does not invent sample records.

## Inventory extraction

Run the inventory extraction after loading the database environment variables:

```sh
python -m smartstock_pipeline.extract_inventory --output /path/to/inventory.csv
```

The command exports only `inventory_id`, `product_id`, `quantity_on_hand`, `reorder_level`, and `last_updated`, in that order, sorted by `inventory_id`. It verifies the required source columns, preserves source values without transformations, and writes the completed UTF-8 CSV atomically. An empty source table produces a header-only CSV; it does not invent sample records.

## Stock-movement extraction

Export the documented `stock_movements` table after loading the database environment variables:

```sh
python -m smartstock_pipeline.extract_stock_movements --output /path/to/stock_movements.csv
```

The command writes `movement_id`, `product_id`, `movement_type`, `quantity`, `movement_date`, and `reference_id` in contract order. It checks required columns and unique movement IDs, uses an atomic UTF-8 CSV write, and logs the extraction run. An empty table yields a header-only file and does not invent movements. The supplied workbook has no stock-movement source, so populated extraction remains unverified until approved source records are provided.

## Orders and order items extraction

Export both related tables to separate CSV files from one read-only, repeatable-read snapshot:

```sh
python -m smartstock_pipeline.extract_orders \
  --orders-output /path/to/orders.csv \
  --order-items-output /path/to/order_items.csv
```

`orders.csv` contains `order_id`, `customer_id`, `order_date`, `status`, and `total_amount`; `order_items.csv` contains `order_item_id`, `order_id`, `product_id`, `quantity`, and `unit_price`. Both datasets are sorted by their primary keys. Required columns and unique primary keys are checked, source values are preserved without transformation, and each UTF-8 CSV is atomically replaced after successful serialization. The `order_id` field is present in both files for relationship tracking. Empty source tables produce header-only CSV files; no sample records are invented.

## Extraction run metadata and log retention

Each implemented exporter and the contract validator write one privacy-safe JSON log per run under `logs/` in the current project directory. Set `SMARTSTOCK_LOG_DIR` to use a different project-controlled directory. Each log contains a unique run ID, table name(s), a `full_snapshot` extraction window, UTC start/end times, success/failure status, read/extracted/rejected counts, validation result, value-free validation error locations when applicable, a sanitized error description, and duration. For combined order exports, counts are recorded separately for `orders` and `order_items`. The current extractors do not implement verified incremental windows; `full_snapshot` must not be interpreted as proof of completeness against an external source.

The log directory is created with mode `0700` and log files with mode `0600`; logs contain metadata only, never source cell values. If the log directory is not safely owned/restricted or a run log cannot be written, the exporter returns a failure rather than treating the output as accepted. Successful logs older than 30 days are pruned when a later run completes; failed and malformed logs are retained for investigation. Do not store logs in a shared or public directory. The stock-movement command now uses the same run-metadata logger, but the supplied workbook has no stock-movement source and the canonical table currently has no rows; do not invent movements or claim populated extraction.

## Incremental extraction and daily handover

Run one incremental batch manually after loading the database environment variables:

```sh
python -m smartstock_pipeline.incremental_pipeline --output-dir /secure/path/batch-YYYYMMDDTHHMMSS
```

The first successful run is a complete baseline; later runs scan a repeatable-read snapshot of all five source tables and emit only rows whose stable primary-key/content hash is new or changed. It writes deletion tombstones to `deletions.csv`, because the source has no verified per-row modified/deleted timestamps. Hashes and keys are retained only in the Pipeline database control tables `pipeline_extraction_row_state` and `pipeline_extraction_watermark`; client row values remain in the source tables. The timestamped watermark is an audit marker, not a SQL date cutoff. This content-based method detects inserts, updates, and deletions as visible in the database snapshot, but it does not prove the external source system has delivered every change.

Each batch contains the five contract CSVs (delta rows after the baseline, headers always included), `deletions.csv`, `extraction_metadata.json`, and `acceptance.json`. `handover_ready.json` is added only for `APPROVED` batches; `MANUAL REVIEW` batches have no ready marker, and `REJECTED`/failed runs are not handed over. The output directory is mode `0700`, files are mode `0600`; failed extraction/validation or failed run logging does not produce a ready marker. If the process stops after committing its database state but before writing that marker, the next run recovers it only when the run ID, approved acceptance record, successful run log, and last-successful DB watermark all match. The downstream Transformation Stage must process only batches whose marker and acceptance record both say `APPROVED`; Stage 1 does not start Stage 2 automatically. Batches are retained under the handover directory without automatic deletion because the consumer/retention deadline has not been approved. Successful run metadata logs continue to follow their 30-day minimum retention policy.

Non-critical schema drift and source-count mismatches are recorded as warnings and place the batch in `MANUAL REVIEW`. The complete batch remains private and has no ready marker; its candidate key/hash state is held in the Pipeline database, the committed watermark is unchanged, and later scheduled runs pause until the review is resolved. An authorized reviewer can record a final decision (with a required identity and note) using:

```sh
python -m smartstock_pipeline.acceptance --batch-dir /secure/path/batch-YYYYMMDDTHHMMSS --decision APPROVED --reviewer "Reviewer Name" --note "Documented review outcome"
```

Use `--decision REJECTED` to reject a reviewed batch. Approval revalidates the five CSV contracts and cross-file relationships, requires matching metadata and a successful restricted run log, commits the candidate snapshot state, and only then writes an `APPROVED` handover marker. Rejection discards the candidate state so the changes are re-exported after the source issue is corrected. A final reviewer decision cannot be overwritten; correct or rerun the batch instead. Critical validation failures and unsuccessful runs remain rejected and can be retried after the underlying issue is corrected.

The scheduled entrypoint is:

```sh
python -m smartstock_pipeline.scheduled_runner
```

It loads only `SMARTSTOCK_DB_*` settings from the owner-only repository `.env`, creates owner-only storage at `~/.local/share/smartstock-pipeline/`, prevents overlapping runs with a file lock, and writes immutable timestamped batches under `handover/`. The root cron job runs daily at **02:00 Asia/Manila**. The time is an operational default chosen to avoid daytime load; change it only through an approved schedule update. The job performs a content-hash incremental scan, not a timestamp-window query.

## Combined one-shot full-snapshot batch

The separately available one-shot full-snapshot runner remains:

```sh
python -m smartstock_pipeline.run_pipeline --output-dir /secure/path/snapshot-YYYYMMDD
```

The destination must be new. The runner creates a private sibling staging directory, exports all five CSVs, validates CSV contracts/relationships plus the live PostgreSQL schema and aggregate source counts, then atomically publishes the complete directory. The package includes `extraction_metadata.json` and `acceptance.json`; `handover_ready.json` is added only when acceptance status is `APPROVED`. A warning batch can be published for review without a ready marker. If extraction, validation, or logging fails, it removes the staged batch and publishes no partial output. This full-snapshot package does not include incremental deletion tombstones or update incremental hash state; consumers must distinguish `extraction_window: full_snapshot` from incremental deltas. `APPROVED` is Stage 1 handover readiness, not business sign-off or proof of upstream completeness.

The content-hash incremental method prevents unchanged rows from being re-exported while retaining full source-table scans for correctness. `full_snapshot` on the legacy exporters and the manual runner is not a verified incremental watermark or proof of completeness against an external source.

## Approved workbook mapping and export

The user-approved workbook adapter maps the staged price list and order trackers into canonical products, orders, and order items. Run the mappers in order after loading the database environment variables:

```sh
python -m smartstock_pipeline.import_workbook_products
python -m smartstock_pipeline.import_workbook_orders
```

Generated IDs are persisted in `workbook_import` mapping tables. The order mapper widens `orders.total_amount` and `order_items.quantity` to unconstrained `NUMERIC` to preserve the source precision, and records unmatched order-item source locators/reason codes in `workbook_import.pipeline_quarantine`. Do not delete quarantined source rows or invent replacements. This workbook has no inventory snapshot or stock-movement source; those canonical tables remain empty rather than being synthesized.

For authorized CSV handover, set a restrictive umask and write files to a mode-0700 directory outside this repository. The exporters include only their canonical contract fields; do not commit client-derived CSVs or include row values in logs or AFFiNE. The workbook's `source_file_sha256` is a source-version fingerprint, not a row-modified timestamp, so the adapter does not claim daily incremental completeness.

## Extraction contract validation

Validate all five CSV contracts, cross-file foreign-key references, the live PostgreSQL schema, and aggregate source row counts before handover. The validator checks exact field order/names, cell data types, PostgreSQL column types/lengths, primary keys, documented foreign keys, and per-table CSV-versus-source record counts from a single SQL statement snapshot. It reports only table/column/row locations and aggregate counts, never cell contents. It does not clean, transform, or export source data, and matching counts are not row-by-row identity proof.

```sh
python -m smartstock_pipeline.validate_contract --products-materials /path/products_materials.csv --inventory /path/inventory.csv --orders /path/orders.csv --order-items /path/order_items.csv --stock-movements /path/stock_movements.csv
```

Use `--csv-only` when no database connection is needed; it skips live-schema and source-count checks. All five CSV paths are required; absent outputs fail validation rather than being treated as empty. Database-backed validation compares aggregate per-table counts but does not prove row-by-row identity or completeness for an unverified incremental window.

## Unit tests

Run the unit tests with:

```sh
python -m unittest discover -s tests -v
```

## PostgreSQL end-to-end test

Run the synthetic Stage 1 integration test against the dedicated local Pipeline
PostgreSQL service with:

```sh
.venv/bin/python scripts/test_stage1_postgres_e2e.py
```

The test requires the owner-only repository `.env` settings and a local
`smartstock_pipeline` database at `127.0.0.1:15432`. It creates and drops only a
uniquely named `smartstock_pipeline_test_*` database; it refuses remote hosts or
other configured source databases. All fixture rows are synthetic. The test checks a five-table baseline, unchanged and changed deltas, deletion tombstones, contract headers, private output permissions, changed deltas held for review, review blocking and approval/rejection state transitions, retry after schema repair, failed-schema non-publication and watermark stability, run metadata, and handover-marker recovery. It does not read or export client rows.

## Stage 2 transformation

The unified CLI is available with `python -m smartstock_pipeline`. Stage 1 extraction and Stage 2 transformation can be run separately, or in one gated invocation. Select `incremental` only when using the database-backed content-hash state; `full-snapshot` performs a separate full export and does not update that incremental state.

Run extraction alone:

```sh
python -m smartstock_pipeline extract \\
  --mode incremental \\
  --output-dir /secure/path/to/new-stage1-batch
```

Run the full approved extraction-to-transformation flow:

```sh
python -m smartstock_pipeline run \\
  --mode incremental \\
  --output-dir /secure/path/to/new-stage1-batch \\
  --transform-output-dir /secure/path/to/new-stage2-output \\
  --config /secure/path/to/approved-stage2-config.json \\
  --state-dir /secure/path/to/stage2-reference-state
```

`run` starts Stage 2 only when Stage 1's metadata, acceptance record, and ready marker agree on the same `APPROVED` run ID. A `MANUAL REVIEW` or rejected Stage 1 batch is held (exit code 2) and is never transformed. Runtime/execution errors return 1. The CLI does not silently approve a batch or invent business mappings.

To transform a previously approved batch without re-extracting:

```sh
python -m smartstock_pipeline transform \\
  --input-dir /secure/path/to/approved-stage1-package \\
  --output-dir /secure/path/to/new-transformation-output \\
  --config /secure/path/to/approved-stage2-config.json \\
  --state-dir /secure/path/to/stage2-reference-state
```

The configuration JSON must be a regular file owned by the current user with mode `0600`. It must explicitly provide `reporting_timezone`, `source_timezone`, `order_status_map`, `eligible_sales_statuses`, `movement_type_map`, and `rejection_threshold` (a fraction from 0 through 1). `fast_moving_min_monthly_quantity` is optional; omitted/null leaves classification values null. These fields intentionally have no inferred production defaults: confirm code mappings, timestamp semantics, and thresholds before processing actual data. The runner requires a matching successful Stage 1 metadata log as well as the five CSV contracts, acceptance record, and ready marker. Full snapshots replace Stage 2 reference state; the initial baseline initializes it; later deltas must follow its exact recorded parent and apply tombstones.

The private output contains nine contract CSVs, a value-free and rule-linked `profile_report.json`, `validation_report.json`, checksummed `manifest.json`, `acceptance.json`, restricted `quarantine.csv` with run/batch/rule lineage, and `exclusion_audit.json`. Only `APPROVED` output gets `handover_ready.json` and advances state. `MANUAL REVIEW`/`REJECTED` runs return exit code 2 and do not advance state; execution errors return 1. Stage 2 does not send the package to Stage 3. Retries use a new empty output directory and attempt ID; the same package/configuration fingerprint gets a stable idempotency key, and an already-consumed incremental parent is rejected.

Verification on 2026-11-29: 10 focused Stage 2 tests and all 81 repository tests passed. Fresh synthetic Stage 1-to-Stage 2 E2E approved the clean fixture (800 inputs; 31/31 checks passed) and held the deliberately invalid fixture (312/800 quarantined; V-10 and V-11 failed; no ready marker or reference-state advance). Measured failure-fixture profile counts are documented in `Documentation/Transformation/Transformation.md` and are synthetic only. V-01–V-11 implementation is covered by tests. Actual-data profiling/acceptance, business configuration approval, and Stage 3 handover remain pending; do not treat synthetic verification as production acceptance.
