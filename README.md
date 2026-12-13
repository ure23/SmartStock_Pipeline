# SmartStock ETL Pipeline — Stages 1–3

This repository implements the SmartStock extraction, transformation, and PostgreSQL warehouse-load stages, with separate documentation and commands for each. Stage 1 validates and exports a five-table source snapshot (daily content-hash deltas after the baseline); Stage 2 profiles and transforms only approved Stage 1 handovers into nine cumulative analytical datasets; Stage 3 validates and transactionally reconciles the dedicated PostgreSQL warehouse to each complete approved snapshot. Stage 1 runs daily at 02:00 Asia/Manila. Stage 2 remains manually invoked; Stage 3 is manually run once for each complete Stage 2 package marked `APPROVED`. This repository does not claim client-data or production acceptance.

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

The destination must be new. The runner creates a private sibling staging directory, exports all five CSVs, validates CSV contracts/relationships plus the live PostgreSQL schema and aggregate source counts, then atomically renames the complete directory into place. If extraction, validation, or logging fails, it removes the staged batch and publishes no partial output. This command is useful for a full snapshot, but does not update incremental hash state.

An empty source table is allowed unless the applicable source contract explicitly requires rows. For such a contract, repeat `--require-rows <table>` (using a canonical source-table name); the run fails validation and publishes no batch when that table returns zero records. No table is marked non-empty by default.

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

## Stage 2 transformation

`smartstock_pipeline.transform` consumes only a Stage 1 handover directory whose manifest, acceptance record, readiness marker, successful run log, CSV contracts, and run IDs agree. It does not query the Stage 1 database. The approved configuration and cumulative reference-state directory are mandatory inputs; business status mappings, movement mappings, and time zones remain explicit. Project defaults are **10 eligible units sold per product per calendar month** for fast/slow classification (`FAST_MOVING` at or above 10) and a **1% rejected-row share** for acceptance. Rejections are quarantined rows divided by all row-level inputs; cleaned-and-retained rows are not rejections. A share at or below 1% may be auto-approved only when all critical checks pass and no review warning exists; a higher share requires manual review. Policy overrides require explicit approval, and each run records its effective thresholds in the manifest. A product-month with no eligible sales is not emitted by the current demand aggregate. Use only owner-restricted configuration/state/output locations and synthetic fixtures for development.

The unified `python -m smartstock_pipeline` CLI can run Stage 1 extraction, Stage 2 transformation, or a gated combined invocation. For individual database-backed runs, use `extract` and `transform` separately; Stage 2 requires an explicit owner-only `--log-dir`. The `run` command accepts `--transform-log-dir` and starts Stage 2 only after the Stage 1 handover is verified as approved. These commands require the configured database for Stage 1; the bundled sample-stage scripts do not.

```sh
python -m smartstock_pipeline extract \
  --mode incremental \
  --output-dir /secure/path/new-stage1-batch

python -m smartstock_pipeline transform \
  --input-dir /secure/path/approved-stage1-batch \
  --output-dir /secure/path/new-stage2-run \
  --config /secure/path/approved-transform-config.json \
  --state-dir /secure/path/stage2-reference-state \
  --log-dir /secure/path/transformation-logs
```

For a gated combined run, supply the explicit Stage 2 output, config, state, and log paths. A held or rejected Stage 1 handover prevents Stage 2 from starting:

```sh
python -m smartstock_pipeline run \
  --mode incremental \
  --output-dir /secure/path/new-stage1-batch \
  --transform-output-dir /secure/path/new-stage2-run \
  --config /secure/path/approved-transform-config.json \
  --state-dir /secure/path/stage2-reference-state \
  --transform-log-dir /secure/path/transformation-logs
```

```sh
python -m smartstock_pipeline.transform \
  --input-dir /secure/path/approved-stage1-batch \
  --output-dir /secure/path/new-stage2-run \
  --config /secure/path/approved-transform-config.json \
  --state-dir /secure/path/stage2-reference-state --log-dir /secure/path/transformation-logs
```

If the run reports `MANUAL REVIEW` because V-12 failed, inspect `profile_report.json` and `empty_output_datasets_needing_review`. A zero-row final dataset must be reviewed before the package can be handed to Stage 3. Re-run the same input to a **new** output directory and acknowledge every exact empty output name, reviewer, and short non-sensitive reason; this acknowledgment does not override other review warnings, and no specific table is assumed to require rows:

```sh
python -m smartstock_pipeline.transform \
  --input-dir /secure/path/approved-stage1-batch \
  --output-dir /secure/path/reviewed-stage2-run \
  --config /secure/path/approved-transform-config.json \
  --state-dir /secure/path/stage2-reference-state --log-dir /secure/path/transformation-logs \
  --acknowledge-empty-dataset fact_inventory_snapshot \
  --acknowledge-empty-dataset fact_stock_movement \
  --empty-dataset-reviewer "Reviewer Name" \
  --empty-dataset-review-note "Reviewed the listed zero-row outputs against this batch."
```

Before transformation, Stage 2 writes a restricted `profile_report.json` for each table with per-column null/format metrics and rule-linked affected counts and percentages, without source cell values. Outputs also include nine loader-contract CSVs, a validation report, quarantine/exclusion audit, manifest/checksums, and acceptance metadata. A separate per-run subdirectory under `--log-dir` contains run metadata, structured events, the validation report, and output information; failed attempts are recorded there without publishing a ready marker or advancing approved reference state. Both the log root and each run directory must be owner-only. A ready marker and reference-state advancement are written only for an approved result. The module has synthetic unit/package tests; this documentation does not claim a client-data run or business approval. Automated log-retention cleanup is not implemented; the deployment owner must choose the approved log path and retention process.

## Unit tests

Run the unit tests with:

```sh
python -m unittest discover -s tests -v
```

The test suite requires the pinned runtime dependencies in `requirements.txt`; install them with `python -m pip install -r requirements.txt`. GitHub Actions runs this database-independent unit suite on pushes and pull requests.

## Stage 3 warehouse load (synthetic verification only)

Apply the analytical target schema explicitly to the dedicated Pipeline database
before loading (never run this against Capstone or production data):

```sh
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f db/warehouse_schema.sql
python -m smartstock_pipeline.load_pipeline \
  --input-dir "$APPROVED_STAGE2_HANDOVER" \
  --storage-check-path "$PGDATA_HOST_PATH" \
  --minimum-free-bytes "$APPROVED_MIN_FREE_BYTES" \
  --log-dir "$STAGE3_LOAD_LOG_DIR"
```

Set each variable from owner-approved deployment configuration. Add another
`--storage-check-path "$PGWAL_HOST_PATH"` when PostgreSQL WAL is on a separate
filesystem. The loader also checks the handover staging and local log filesystems.
It has no default reserve: an operator-approved positive byte threshold is required
for every checked path.

The loader accepts only a complete `FULL_CUMULATIVE` package with `SUCCESS`
`manifest.json`, a matching `APPROVED` `acceptance.json`, and exactly nine
dataset entries. Each entry declares `file`, ordered `columns`, `record_count`,
and SHA-256 `sha256`; paths must remain within the package. CSV headers, row
counts, checksums, primary keys, required values, foreign keys, numeric/domain
constraints, and post-load values/counts are checked. The loader uses PostgreSQL
COPY into temporary tables, a transaction-scoped advisory lock, and one
transaction to reconcile target keys to the complete snapshot: missing keys are
deleted, matched keys are updated in place, and only new keys are inserted. Any
failure rolls back to the prior target snapshot. Incremental-only Stage 2 packages are refused.

Run the isolated synthetic PostgreSQL integration check with:

```sh
.venv/bin/python scripts/test_load_pipeline_postgres_e2e.py
```

The test reads owner-only settings from `/root/tmp/SmartStock_Pipeline/.env`
(override with `SMARTSTOCK_TEST_ENV_FILE`), creates and drops only a uniquely
named `smartstock_pipeline_test_*` database on the loopback Pipeline service,
and uses synthetic fixtures only. Before it creates the disposable database,
provide `SMARTSTOCK_TEST_STORAGE_PATHS` (host-visible PostgreSQL data/WAL path(s),
separated with the platform path separator) and positive
`SMARTSTOCK_TEST_MIN_FREE_BYTES`. The E2E test verifies durable run/table audit
records, sanitized references for rejected FK, duplicate-key, and typed-COPY
rows, same-manifest duplicate skipping, and rollback preservation. The retry
unit tests cover transient-error classification and the 5/10-minute backoff
without waiting. It does not load, inspect, or export client-derived
transformation files. Run it only when creation and deletion of that disposable
test database are specifically authorized. The loader uses database-backed
audit records plus a private local per-attempt JSON log; scheduled execution,
notifications, retention cleanup, and raw row-quarantine files are not implemented.

## PostgreSQL end-to-end test

Run the synthetic Stage 1 integration test against the dedicated local Pipeline
PostgreSQL service with:

```sh
.venv/bin/python scripts/test_stage1_postgres_e2e.py
```

The test requires the owner-only repository `.env` settings and a local
`smartstock_pipeline` database at `127.0.0.1:15432`. It creates and drops only a
uniquely named `smartstock_pipeline_test_*` database; it refuses remote hosts or
other configured source databases. It also requires `SMARTSTOCK_TEST_STORAGE_PATHS`
and positive `SMARTSTOCK_TEST_MIN_FREE_BYTES` before creating the disposable
database. All fixture rows are synthetic. The test
checks a five-table baseline, unchanged and changed deltas, deletion tombstones,
contract headers, private output permissions, changed deltas held for review, review blocking and approval/rejection state transitions, retry after schema repair, failed-schema non-publication and watermark stability, run metadata, and handover-marker recovery. It does not read or export client rows.

## Pipeline snapshot dashboard

Open [SmartStock Pipeline Snapshot Dashboard](<Documentation/Pipeline Dashboard/SmartStock-Pipeline-Dashboard.html>) in a modern browser. Its **Load snapshot** view reads the nine Stage 2 CSVs from one output package into the current browser tab, checks their file names, headers, and row shapes, and displays the actual loaded records and derived summaries. Optional `manifest.json`, `acceptance.json`, and `handover_ready.json` files let it check handover metadata and SHA-256 values where supported.

This standalone viewer is separate from SmartStock Capstone and does not call an API, save files, or write to PostgreSQL. It does not execute Stage 3; use the documented Stage 3 CLI workflow to load an approved complete handover into the Pipeline warehouse.

For the included synthetic fixtures, run one sample stage at a time with `bash ./RUN_STAGE.sh stage1-success`, `bash ./RUN_STAGE.sh stage2-transform`, or `bash ./RUN_STAGE.sh stage3-preflight`. See [`RUN_STAGES.md`](RUN_STAGES.md) for the expected-failure case and Windows/WSL setup. Generated runs stay under `sample_datasets/run_outputs/`, which is ignored by Git.

## BAT405 review presentation

Open [Presentation/BAT405-Pipeline-Review.html](Documentation/Presentation/BAT405-Pipeline-Review.html) for a nine-slide walkthrough of the source-to-warehouse flow, declared warehouse relationships, verified synthetic tests, and remaining acceptance gates. Use the arrow keys or on-screen controls to navigate. The deck reports synthetic verification only; it does not claim client-data correctness, production operation, team approval, or formal acceptance.

See [BAT405 Issue-to-Artifact Traceability](Documentation/Traceability/BAT405-Issue-Traceability.md) for the issue-to-file/commit/test evidence map and [BAT405 Rubric Assessment](Documentation/Traceability/BAT405-Rubric-Assessment.md) for the four-PDF criterion scores, evidence, and unresolved external gates. GitHub issue bodies #1–#28 include retrospective acceptance criteria and crosswalk links; all remain closed, and original commit chronology is unchanged.
