# Stage 1: Data Extraction Documentation

## SmartStock Inventory and Delivery Tracking System Analytics Pipeline

**Objective**

The goal of this stage is to extract data from the SmartStock PostgreSQL database using Python and prepare a documented, traceable, and validated dataset containing the required product, inventory, order, order item, and stock movement records for the next stage of the data pipeline.

## 1. Data Source and Extraction Specifications

### 1.1 Source System

**Source System:** SmartStock Inventory and Delivery Tracking System

**Purpose:**

The SmartStock system manages inventory, product/material, order, and stock movement information for Glassram Glass and Aluminum Supply. The records stored in the system will serve as the source data for inventory and transaction analytics.

### 1.2 Source Database or File

**Database Management System:** PostgreSQL

**Source Database:** SmartStock PostgreSQL Database

**File Format:** CSV

PostgreSQL is used as the primary database for structured SmartStock information. The selected source tables contain product/material, inventory, order, order item, and stock movement records required by the analytics pipeline.

### 1.3 Extraction Method

**Extraction Type:** Incremental Extraction

**Extraction Tool:** Python with SQL queries

**Extraction Process:**

Python connects to the SmartStock PostgreSQL database and compares each repeatable-read source snapshot with the prior successfully committed primary-key/content-hash state. The first run emits a full baseline; subsequent runs emit new or changed rows and deletion tombstones. The extracted records are prepared as raw data for validation before proceeding to the Transformation Stage.

**Incremental Extraction Field and Logic:**

The current schema does not provide a reliable row-modified timestamp across all five tables. `products_materials.updated_at` and `inventory.last_updated` exist in the contract but are not consistently populated or verified as change watermarks; `orders.order_date` and `stock_movements.movement_date` are business-event dates, not update timestamps; `order_items` has no documented modified-at field. Stage 1 therefore uses a database-resident content snapshot: under one repeatable-read source snapshot, it hashes canonical contract values per stable primary key and compares them with the prior successful snapshot. New and changed rows are exported; removed keys are emitted as deletion tombstones. The DB watermark stores the last successful run ID/time, not a source timestamp cutoff.

The initial successful run exports the full baseline. Each later run scans all rows to detect changes, but exports only new/changed records plus deletions. Source keys and SHA-256 row hashes remain in Pipeline database control tables; source row values remain in the canonical source tables. This detects changes visible in the selected database, not changes that have not yet reached it. Failed validation does not advance the watermark; unchanged rows are not re-exported. Downstream consumers must apply updates/deletion tombstones idempotently by stable primary key.

**Extraction Schedule:**

The installed host cron job runs the content-hash incremental entrypoint daily at 02:00 Asia/Manila. Each run writes an immutable, owner-only handover batch and acceptance record. The `handover_ready.json` marker is present only when the batch is `APPROVED`; Stage 2 must verify that both the marker and acceptance record name the same run and say `APPROVED`. Stage 1 does not trigger Stage 2 automatically.

**Current implementation status:** `smartstock_pipeline.incremental_pipeline` performs the initial baseline and subsequent content-hash delta extraction; `smartstock_pipeline.scheduled_runner` is the scheduled entrypoint. The separate `smartstock_pipeline.run_pipeline` command remains an on-demand full-snapshot batch. Incremental completeness is limited to changes visible in the selected PostgreSQL snapshot; it does not claim completeness against an external system.

### 1.4 Extraction Scope

The extraction includes only the five SmartStock source tables required by the analytics pipeline. Their complete column contracts, types, keys, relationships, and inclusion reasons are listed in Sections 2 and 6. The initial run exports the baseline; later runs scan the full repeatable-read snapshot and export only new or changed rows plus deletion tombstones, based on primary-key/content-hash comparison. The extraction window is a run-to-run content comparison, not a business-date cutoff.

| Source Table / Data | Extraction Purpose |
|---|---|
| `products_materials` | Retrieve product and material information |
| `inventory` | Retrieve current inventory and stock level information |
| `orders` | Retrieve order and transaction information |
| `order_items` | Retrieve product quantities and item-level transaction information |
| `stock_movements` | Retrieve historical stock movement information |

The content comparison detects new, changed, and deleted keys visible in the current database snapshot. It scans all five source tables and is not bounded by a business-date or source-timestamp cutoff.

### 1.5 Source Limitations and Assumptions

The following limitations and assumptions apply:

- SmartStock records must be available in PostgreSQL before extraction begins.
- Python must be able to establish a valid connection to PostgreSQL.
- Required source tables and columns must exist.
- The incremental extraction detects content changes in the current database snapshot using stable primary keys and SHA-256 hashes of canonical row values; no verified row-modified timestamp is available across the five tables.
- The previous successful run ID and hash state are maintained in the Pipeline database. Failed validation or export does not advance this state.
- Historical records are limited to the data available in the source database.
- Unexpected database schema changes may cause extraction validation to fail.
- Database connectivity problems may interrupt an extraction run.
- The current source schema does not contain dedicated purchase transaction tables for annual purchased-material analysis.
- Incremental extraction requires stable primary keys and a repeatable-read database snapshot; when source-modified timestamps are unavailable, content hashes identify new, updated, and deleted records visible in PostgreSQL.

## 2. Source Tables and Column Specification

### 2.1 `products_materials`

**Purpose**

The `products_materials` table contains information identifying and classifying the products and materials managed by SmartStock.

| Column | Data Type | Key / Constraint | Purpose |
|---|---|---|---|
| `product_id` | INT | Primary Key | Unique product/material identifier |
| `product_name` | VARCHAR(150) | — | Product/material name |
| `category` | VARCHAR(100) | — | Product/material category |
| `unit_price` | DECIMAL(12,2) | — | Unit price |
| `reorder_level` | INT | — | Reorder reference level |
| `status` | VARCHAR(30) | — | Product/material status |
| `updated_at` | TIMESTAMP | — | Latest update date and time |

**Reason for inclusion:** Product and material information is required to identify the items used in inventory and transaction analysis.

### 2.2 `inventory`

**Purpose**

The `inventory` table contains the current quantity and inventory status of products and materials.

| Column | Data Type | Key / Constraint | Purpose |
|---|---|---|---|
| `inventory_id` | INT | Primary Key | Unique inventory identifier |
| `product_id` | INT | Foreign Key → products_materials(product_id) | Identifies the related product/material |
| `quantity_on_hand` | INT | — | Current available quantity |
| `reorder_level` | INT | — | Reorder reference level |
| `last_updated` | TIMESTAMP | — | Latest inventory update |

**Reason for inclusion:** Inventory records are required for inventory level monitoring and inventory-related analysis.

### 2.3 `orders`

**Purpose**

The `orders` table contains customer order and transaction information.

| Column | Data Type | Key / Constraint | Purpose |
|---|---|---|---|
| `order_id` | INT | Primary Key | Unique order identifier |
| `customer_id` | INT | Foreign Key | Identifies the related customer |
| `order_date` | DATE | — | Date the order was placed |
| `status` | VARCHAR(30) | — | Current order status |
| `total_amount` | NUMERIC | — | Total order amount |

**Reason for inclusion:** Order records are required for monthly sales and transaction analysis.

### 2.4 `order_items`

**Purpose**

The `order_items` table contains the individual products/materials included in each order.

| Column | Data Type | Key / Constraint | Purpose |
|---|---|---|---|
| `order_item_id` | INT | Primary Key | Unique order item identifier |
| `order_id` | INT | Foreign Key → orders(order_id) | Identifies the related order |
| `product_id` | INT | Foreign Key → products_materials(product_id) | Identifies the related product/material |
| `quantity` | NUMERIC | — | Quantity ordered |
| `unit_price` | DECIMAL(12,2) | — | Unit price |

**Reason for inclusion:** Order item records are required to analyze product-level transaction quantities and support demand forecasting.

### 2.5 `stock_movements`

**Purpose**

The `stock_movements` table contains records of changes in product/material stock.

| Column | Data Type | Key / Constraint | Purpose |
|---|---|---|---|
| `movement_id` | INT | Primary Key | Unique stock movement identifier |
| `product_id` | INT | Foreign Key → products_materials(product_id) | Identifies the related product/material |
| `movement_type` | VARCHAR(30) | — | Type of stock movement |
| `quantity` | INT | — | Quantity involved in the movement |
| `movement_date` | TIMESTAMP | — | Date and time of the stock movement |
| `reference_id` | INT | — | Reference to the related transaction |

**Reason for inclusion:** Stock movement records are required for monthly inventory movement analysis and fast-moving and slow-moving product classification.

### 2.6 Source Relationships

| Relationship | Description |
|---|---|
| `products_materials → inventory` | One product/material can have inventory records through `inventory.product_id`. |
| `products_materials → order_items` | One product/material can appear in many order item records through `order_items.product_id`. |
| `orders → order_items` | One order can contain many order item records through `order_items.order_id`. |
| `products_materials → stock_movements` | One product/material can have many stock movement records through `stock_movements.product_id`. |

## Unified extraction and transformation CLI

The stages have separate commands; the explicit `run` command provides an optional, acceptance-gated handoff from extraction to transformation. It does not change the scheduled runner, which continues to stop after Stage 1.

```sh
# Stage 1 only
python -m smartstock_pipeline extract \
  --mode incremental \
  --output-dir /secure/path/to/new-stage1-batch

# Run Stage 1, then Stage 2 only if Stage 1 publishes an approved handover
python -m smartstock_pipeline run \
  --mode incremental \
  --output-dir /secure/path/to/new-stage1-batch \
  --transform-output-dir /secure/path/to/new-stage2-output \
  --config /secure/path/to/approved-stage2-config.json \
  --state-dir /secure/path/to/stage2-reference-state
```

Use `--mode full-snapshot` to invoke the full-snapshot Stage 1 runner instead. The output directory for each stage must be new. The combined command checks that the Stage 1 manifest, acceptance record, and ready marker agree on the same `APPROVED` run ID before invoking Stage 2; `MANUAL REVIEW` and rejected batches remain held, with exit code 2. Runtime errors return exit code 1. Stage 2 still validates the package and its required successful Stage 1 log independently. No approval is synthesized, and Stage 2 business rules must be supplied in the owner-only configuration file.

## 3. Extraction Validation and Data Quality Checks

The extraction validation checks are used to verify that the required SmartStock data was successfully accessed, retrieved, and prepared for the succeeding Transformation Stage. The checks focus only on the extraction process and do not include data cleaning, standardization, or business transformations.

### 3.1 Validation Checks

| Check Name | Target | Purpose | Validation Criteria |
|---|---|---|---|
| Source Connection and Accessibility | SmartStock PostgreSQL database | Verify that the source database can be accessed before extraction | The PostgreSQL connection is successfully established |
| Required Tables | `products_materials`, `inventory`, `orders`, `order_items`, `stock_movements` | Verify that all required source tables are available | All required tables are accessible and can be queried |
| Required Columns | Selected columns from the source tables | Verify that the fields required for extraction exist | All documented required columns are present and accessible |
| Required Identifiers | Primary and foreign key columns | Verify that records can be identified and related during extraction | Required identifier columns are present in the extracted data |
| Primary Key Uniqueness | Primary key columns | Verify that source records have unique identifiers | No duplicate primary key values are found within the extracted records |
| Record Count | Repeatable-read source snapshot, changed-row CSVs, and deletion tombstones | Reconcile per-table snapshot/read and emitted counts | Metadata reports the full source row counts scanned, changed rows exported, and deleted keys; these are separate measures and are not expected to be equal |
| Extraction Completeness | Full repeatable-read source snapshot and prior hash state | Verify the complete set of changes visible in this database snapshot | Every new/changed row and deleted key is emitted; unchanged rows are skipped. This does not prove external-source delivery completeness. |
| Configured Non-empty Table | Only tables explicitly named with `--require-rows` in the manual full-snapshot runner | Enforce a source contract that requires at least one record | Each configured table has at least one row; otherwise validation fails and no batch is published. No source table is treated as non-empty by default. |
| Extraction Error Check | Python extraction process | Detect errors that occur while retrieving source data | No unhandled extraction errors are encountered |
| Extraction Interruption Check | Extraction run | Verify that the extraction process finishes successfully | The extraction run completes without interruption |

**Scope Limitation:** The validation checks are limited to the extraction stage. Data cleaning, data standardization, duplicate handling, missing-value treatment, and business transformations will be documented in the succeeding Transformation Stage.

The manual full-snapshot runner accepts repeatable `--require-rows <table>` arguments only when the applicable source contract explicitly says that a table must contain records. An empty optional source is still exported as a header-only CSV; an empty explicitly required source fails validation and the atomic runner publishes no handover. The default required-row set is empty so this implementation does not invent table-specific business rules.

## 4. Extraction Metadata and Log Specification

The implemented exporters, contract validator, and incremental runner write a privacy-safe JSON metadata record when each run finishes. By default, logs are written to `logs/` relative to the process working directory; `SMARTSTOCK_LOG_DIR` or an explicit `log_dir` may select another project-controlled location. The incremental record carries `initial_baseline` or `content_changes_since:<previous_run_id>`; its `records_read` counts reflect the full source snapshot scanned, while `records_extracted` counts only new/changed rows. Deletions are reported separately in the batch manifest and `deletions.csv`. The successful run ID/time and row hashes are stored in database control tables, and the handover-ready marker is written only after validation, state commit, and successful run logging. These checks establish the batch's schema/relationship validity and content-diff processing against the current database snapshot; they do not establish completeness against an external source.

| Field Name          | Purpose                                                                 | Example Value / Format         |
| ------------------- | ----------------------------------------------------------------------- | ------------------------------ |
| `pipeline_run_id`   | Uniquely identifies each extraction run.                                | `RUN-20261009-001`             |
| `table_names`       | Identifies the source table or tables included in the run.             | `["products_materials"]`       |
| `start_timestamp`   | Records when extraction begins.                                         | `2026-10-09T08:00:00Z`          |
| `end_timestamp`     | Records when extraction finishes.                                       | `2026-10-09T08:00:05Z`          |
| `extraction_status` | Indicates whether the extraction completed successfully.                | `SUCCESS / FAILED`             |
| `records_read`      | Number of records retrieved by the source query.                        | `250`                          |
| `records_extracted` | Number of records successfully included in the extraction output.       | `250`                          |
| `records_rejected`  | Number of records not included in the extraction output, if applicable. | `0`                            |
| `extraction_window` | Specifies baseline or last successful content-snapshot run | `initial_baseline` or `content_changes_since:RUN-...` |
| `validation_result` | Records the outcome of extraction validation.                           | `PASS`                  |
| `records` | Per-table `records_read`, `records_extracted`, and `records_rejected` counts. | `{"orders":{"records_read":250,"records_extracted":12,"records_rejected":0}}` |
| `error_message`     | Documents the error encountered, if any.                                | `NULL`                         |
| `validation_errors` | Stores table/column/row-level validation diagnostics without cell values. | `[]` or value-free location messages |
| `validation_warnings` | Stores non-critical, value-free diagnostics that require review. | `[]` or location-only warnings |
| `acceptance_status` | Records the handover decision, separate from technical run success. | `APPROVED / MANUAL REVIEW / REJECTED / NOT_EVALUATED` |
| `log_ref` | Identifies the restricted JSON log used for audit and recovery. | `logs/RUN-<uuid>.json` |
| `duration_seconds` | Records the total extraction time in seconds.                           | `5.0`                          |

The metadata values shown above are examples only. Actual values will depend on the results of each extraction run.

The current exporters record `products_materials`, `inventory`, `orders`, `order_items`, and `stock_movements`; the combined order run includes separate counts for both order tables. The validator records a separate validation-run log, including value-free failure diagnostics, and compares aggregate per-table CSV and source row counts when connected to PostgreSQL. The stock-movement exporter is implemented, but the workbook does not provide movement records and the canonical source table is currently empty, so populated movement extraction is unverified.

The initial baseline includes all currently available rows in the five selected tables. Later batches contain changed rows plus deletion tombstones. Actual record coverage remains limited to the records present in the selected PostgreSQL snapshot when the repeatable-read transaction begins.

The content-hash window compares the current snapshot with the previous successfully committed hash state. The database records the last successful run ID/time, but does not use a source date/timestamp as a cutoff. The scheduled run time is 02:00 Asia/Manila; the full source tables are scanned to detect updates and deletes that may affect older business dates.

The metadata and logs will be used to monitor extraction runs, identify failed or incomplete extractions, support troubleshooting, provide an audit trail, and assist in recovery or reruns when an extraction does not complete successfully.

## 5. Log Retention and Access

The implemented extraction logs use a minimum 30-day retention period for successful runs. Expired successful JSON logs are pruned after 30 days when a later extraction run completes. Failed and unrecognized logs are retained for investigation; logs needed for an open audit, troubleshooting activity, or recovery must be preserved beyond the minimum period. The run-log directory and files are owner-restricted (directory mode `0700`, file mode `0600`) and must remain in project-controlled storage.

| Requirement            | Specification                                                                                                                                        |
| ---------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| Log Retention Period   | At least 30 days after each extraction run.                                                                                                          |
| Justification          | Allows recent extraction runs to be reviewed for troubleshooting, auditing, and recovery.                                                            |
| Storage Location       | Default: `logs/` relative to the process working directory; override with `SMARTSTOCK_LOG_DIR` or `log_dir`. The resolved directory must be project-controlled and owner-restricted. |
| Access Permissions     | Access limited to authorized project team members responsible for the ETL pipeline.                                                                  |
| Archiving Requirements | Logs required for ongoing investigations or audits may be retained beyond the standard retention period.                                             |
| Deletion Rules         | Logs must not be deleted before the end of the defined retention period or while they are still required for troubleshooting, auditing, or recovery. |
| Responsible Process    | The designated ETL or project administrator will manage log retention, archiving, and deletion.                                                      |

The default storage is `logs/` relative to the extraction process working directory; the `SMARTSTOCK_LOG_DIR` environment variable or explicit `log_dir` argument may point to an alternate project-controlled location. Successful logs older than 30 days are removed only when a subsequent extraction run invokes retention cleanup. Failed, malformed, and otherwise unrecognized records are not automatically removed. Retention does not automatically know whether a successful log is still needed for an audit or recovery; operators must archive or preserve such records before cleanup. Logs are created with restrictive permissions; the authorized project operator is responsible for protecting any configured alternate log directory.

## 6. Extraction Data Contract and Naming Convention

### 6.1 Required Schema

The extraction data contract defines the expected source tables, fields, data types, and required identifiers and constraints of the SmartStock Inventory and Delivery Tracking System Analytics Pipeline. The source data comes from the SmartStock PostgreSQL database and is prepared for CSV output.

| Source | Expected Fields | Data Types | Required Identifiers and Constraints |
|---|---|---|---|
| `products_materials` | `product_id`, `product_name`, `category`, `unit_price`, `reorder_level`, `status`, `updated_at` | INT, VARCHAR(150), VARCHAR(100), DECIMAL(12,2), INT, VARCHAR(30), TIMESTAMP | `product_id` — Primary Key |
| `inventory` | `inventory_id`, `product_id`, `quantity_on_hand`, `reorder_level`, `last_updated` | INT, INT, INT, INT, TIMESTAMP | `inventory_id` — Primary Key; `product_id` — Foreign Key referencing `products_materials.product_id` |
| `orders` | `order_id`, `customer_id`, `order_date`, `status`, `total_amount` | INT, INT, DATE, VARCHAR(30), NUMERIC | `order_id` — Primary Key; `customer_id` — Related Identifier |
| `order_items` | `order_item_id`, `order_id`, `product_id`, `quantity`, `unit_price` | INT, INT, INT, NUMERIC, DECIMAL(12,2) | `order_item_id` — Primary Key; `order_id` — Foreign Key referencing `orders.order_id`; `product_id` — Foreign Key referencing `products_materials.product_id` |
| `stock_movements` | `movement_id`, `product_id`, `movement_type`, `quantity`, `movement_date`, `reference_id` | INT, INT, VARCHAR(30), INT, TIMESTAMP, INT | `movement_id` — Primary Key; `product_id` — Foreign Key referencing `products_materials.product_id`; `reference_id` — Related Identifier |

The expected fields and data types must follow the documented source schema. Primary keys identify individual records, while documented foreign keys establish relationships between tables. Related identifiers must be checked against the actual database schema before being treated as foreign keys. Required fields and applicable constraints must be validated during extraction, and any inconsistencies must be recorded in the extraction logs.

## 6.2 Naming Convention

The SmartStock extraction pipeline follows consistent naming rules to maintain readability and consistency across the PostgreSQL source tables, extraction scripts, and CSV output files.

| Naming Rule | Specification |
|---|---|
| Column Naming Format | Use lowercase letters and `snake_case`, where multiple words are separated by underscores. Examples include `product_name`, `quantity_on_hand`, and `movement_date`. |
| Abbreviations | Avoid unnecessary abbreviations and use descriptive names that clearly represent the stored data. Existing source column names should be retained unless a justified mapping is documented. |
| Naming Consistency | Use the same column names consistently in the pipeline documentation, extraction scripts, and corresponding CSV output fields. |
| Primary Key Naming | Use the entity name followed by `_id`, such as `product_id`, `inventory_id`, `order_id`, `order_item_id`, and `movement_id`. |
| Foreign Key Naming | Use the referenced entity name followed by `_id` when a foreign-key relationship exists. Examples include `product_id` in `inventory` and `order_items`, and `order_id` in `order_items`. |

These naming conventions help ensure that extracted fields remain identifiable and consistent throughout the pipeline. Any approved changes to field names must be documented in the source-to-standardized field mapping.

## 6.3 Source-to-Standardized Field Mapping

The source-to-standardized field mapping documents how every source column is represented in the extracted datasets. The SmartStock pipeline retains the documented source column names and data types unless a justified and documented transformation is required.

| Source Column | Standardized Column | Source Type | Target Type | Mapping Type |
|---|---|---|---|---|
| `products_materials.product_id` | `product_id` | INTEGER | INTEGER | Direct mapping |
| `products_materials.product_name` | `product_name` | VARCHAR(150) | VARCHAR(150) | Direct mapping |
| `products_materials.category` | `category` | VARCHAR(100) | VARCHAR(100) | Direct mapping |
| `products_materials.unit_price` | `unit_price` | DECIMAL(12,2) | DECIMAL(12,2) | Direct mapping |
| `products_materials.reorder_level` | `reorder_level` | INTEGER | INTEGER | Direct mapping |
| `products_materials.status` | `status` | VARCHAR(30) | VARCHAR(30) | Direct mapping |
| `products_materials.updated_at` | `updated_at` | TIMESTAMP | TIMESTAMP | Direct mapping |
| `inventory.inventory_id` | `inventory_id` | INTEGER | INTEGER | Direct mapping |
| `inventory.product_id` | `product_id` | INTEGER | INTEGER | Direct mapping |
| `inventory.quantity_on_hand` | `quantity_on_hand` | INTEGER | INTEGER | Direct mapping |
| `inventory.reorder_level` | `reorder_level` | INTEGER | INTEGER | Direct mapping |
| `inventory.last_updated` | `last_updated` | TIMESTAMP | TIMESTAMP | Direct mapping |
| `orders.order_id` | `order_id` | INTEGER | INTEGER | Direct mapping |
| `orders.customer_id` | `customer_id` | INTEGER | INTEGER | Direct mapping |
| `orders.order_date` | `order_date` | DATE | DATE | Direct mapping |
| `orders.status` | `status` | VARCHAR(30) | VARCHAR(30) | Direct mapping |
| `orders.total_amount` | `total_amount` | NUMERIC | NUMERIC | Direct mapping; preserve source precision |
| `order_items.order_item_id` | `order_item_id` | INTEGER | INTEGER | Direct mapping |
| `order_items.order_id` | `order_id` | INTEGER | INTEGER | Direct mapping |
| `order_items.product_id` | `product_id` | INTEGER | INTEGER | Direct mapping |
| `order_items.quantity` | `quantity` | NUMERIC | NUMERIC | Direct mapping; preserve source precision |
| `order_items.unit_price` | `unit_price` | DECIMAL(12,2) | DECIMAL(12,2) | Direct mapping |
| `stock_movements.movement_id` | `movement_id` | INTEGER | INTEGER | Direct mapping |
| `stock_movements.product_id` | `product_id` | INTEGER | INTEGER | Direct mapping |
| `stock_movements.movement_type` | `movement_type` | VARCHAR(30) | VARCHAR(30) | Direct mapping |
| `stock_movements.quantity` | `quantity` | INTEGER | INTEGER | Direct mapping |
| `stock_movements.movement_date` | `movement_date` | TIMESTAMP | TIMESTAMP | Direct mapping |
| `stock_movements.reference_id` | `reference_id` | INTEGER | INTEGER | Direct mapping |

The standardized column names must remain consistent throughout the extraction documentation, scripts, and output datasets. If a source column is renamed or its data type is converted, the mapping must be updated to identify the source field, standardized field, source type, target type, and mapping operation. This table follows the declared source schema in `db/schema.sql`; verify it against the deployed source catalog before a production extraction and version the contract after an approved schema change.

**Precision note:** `orders.total_amount` and `order_items.quantity` are unconstrained PostgreSQL `NUMERIC` fields; do not narrow them to `DECIMAL(12,2)` or `INTEGER`. Stock movement and inventory quantities remain `INTEGER` as declared in the source schema.

### 6.4 Schema Consistency

The extraction process will check whether the source tables, column names, data types, and required identifiers match the documented schema. Unexpected changes will be handled as follows:

- **Column Name Changes:** If a required column is renamed or unavailable, the issue will be flagged and recorded in the extraction log. Extraction will not proceed if the affected column is necessary for the process.
- **Data Type Changes:** If a column's data type differs from the documented schema, the change will be flagged for review to determine its effect on extraction and the expected output.
- **Missing Required Fields:** If a required column or identifier is missing, schema validation will fail, and the issue will be recorded in the extraction log.
- **Unexpected Additional Columns:** Additional columns will not automatically be included in the output unless they are reviewed and approved.
- **Approved Schema Changes:** Approved changes will be documented and reflected in the Python extraction script when necessary.

Schema validation results and related errors will be recorded in the extraction logs to maintain consistency between the source database, extraction script, and output dataset.

The implemented validator is `smartstock_pipeline.validate_contract`. It validates all five CSV contracts using exact header names/order and parses each non-empty value against the documented field type without rewriting it. It checks that exported foreign-key values resolve to primary keys in the related CSVs, and checks PostgreSQL source column types/lengths, primary keys, and documented foreign keys. In database-backed mode, it compares each validated CSV row count with the corresponding source-table `COUNT(*)` values returned by one SQL statement snapshot. Error messages contain table/column/row locations and aggregate counts only; they never print client cell values.

The validator requires a CSV path for every contract, including `stock_movements`; it does not substitute a missing file with an empty one. `--csv-only` validates file contracts without a database connection and skips source-schema/count checks. Database-backed count reconciliation checks aggregate row totals, not row-by-row identity, incremental watermark coverage, or completeness against an external source. The validator preserves original source values and performs no cleaning or business transformation.

# 7. Extraction Acceptance and Handover Rules

The extraction stage must validate the extracted data before passing it to the Transformation Stage. These rules define the conditions for accepting, reviewing, or rejecting the extracted data to ensure that it is complete, accessible, and ready for the next stage.

## 7.1 Automatic Approval

The extracted data can proceed automatically when all critical validation checks pass.

- All five required source tables are accessible: `products_materials`, `inventory`, `orders`, `order_items`, and `stock_movements`.
- All required columns and identifiers are present.
- Primary key values are unique within the extracted records.
- The extracted record counts match the results returned by the source extraction queries.
- The extraction completes successfully within the defined extraction window.
- All required CSV output files are generated and readable.
- No critical extraction errors are encountered.

When all critical conditions are met and there are no non-critical warnings, the extraction status will be marked as **APPROVED**, and the data can proceed to the Transformation Stage. The immutable batch always records `acceptance.json`; only an `APPROVED` decision receives a `handover_ready.json` marker.

## 7.2 Manual Review

Manual review is required when non-critical warnings or unexpected results need further investigation.

Examples include:

- The extracted record count differs from the expected count and requires verification.
- Unexpected additional columns are found in the source schema.
- Non-critical warnings appear in the extraction logs.
- Unexpected results require confirmation before the data can proceed.

The pipeline must hold the affected data until an authorized team member reviews the issue. The reviewer must document findings and decide whether the data can be accepted or must be extracted again. For incremental runs, candidate hashes are stored separately while the prior watermark remains unchanged; new scheduled runs pause until the review is resolved. Approval commits the candidate snapshot; rejection discards it so the same changes are eligible for extraction again.

**Responsible Role:** Assigned ETL Team Member or designated project team member.

## 7.3 Rejection or Failure

The extracted data must be rejected when a critical issue prevents it from meeting the required validation conditions.

Examples include:

- The SmartStock PostgreSQL database cannot be accessed.
- A required source table or column is missing or inaccessible.
- A required identifier is missing or primary key values are duplicated.
- The extraction fails before all required records are retrieved.
- A required CSV output file is missing, incomplete, or unreadable.
- A critical extraction error prevents the data from being validated.

When a critical failure occurs, the pipeline must stop the handover process and record the error in the extraction log. The extraction may be retried if the problem is temporary. If the problem persists, the pipeline must remain stopped until the issue is resolved. Failed or incomplete data must not proceed to the Transformation Stage.

## 7.4 Handover

After the extraction is approved, the extracted data and its supporting records will be prepared for the Transformation Stage.

The handover must include:

- **Extracted Data:** The five table CSVs (`products_materials`, `inventory`, `orders`, `order_items`, `stock_movements`) plus `deletions.csv` for removed keys. The initial batch is a full baseline; later files contain only new/changed rows.
- **Extraction Metadata:** Pipeline run ID, source table names, UTC start/end timestamps in the privacy-safe run log, extraction status, full rows-read counts, changed-row counts, rejected counts, and extraction window. `extraction_metadata.json` includes the run-log reference.
- **Validation and Acceptance Results:** `acceptance.json` records the final decision, validation warnings, reviewer identity/note when applicable, and the run-log reference. Critical CSV/schema/relationship validation failures reject the run; non-critical schema drift or source-count mismatches hold it for review. These checks are limited to the selected database snapshot and do not prove that an upstream external source delivered every change.
- **Extraction Logs:** Privacy-safe, owner-only records of successful/failed operations, validation diagnostics, and actions needed for recovery. A handover-ready batch requires a matching successful log record.
- **Handover Status:** `handover_ready.json` is emitted only for `APPROVED` batches, and its run ID must match both `acceptance.json` and `extraction_metadata.json`. `MANUAL REVIEW` batches are held without this marker. The marker denotes technical extraction readiness, not Stage 2 business approval.

The receiving stage must verify that the required output files and supporting records are available. Data cleaning, standardization, and business transformations will be handled in the Transformation Stage.

## 7.5 Decision Rules

| Overall Condition | Acceptance Decision | Pipeline Action |
|---|---|---|
| All required tables PASS | APPROVED | Proceed to Transformation |
| One or more non-critical WARNING | MANUAL REVIEW | Hold pipeline |
| One or more critical FAIL | REJECTED | Stop/retry extraction as appropriate |

`MANUAL REVIEW` is used for non-critical schema drift (unexpected source columns) and aggregate source-count mismatches. The complete batch remains private and has no `handover_ready.json`. A designated reviewer records a final decision and written rationale with:

```sh
python -m smartstock_pipeline.acceptance --batch-dir /path/to/batch --decision APPROVED --reviewer "Reviewer Name" --note "Review findings and rationale"
```

The reviewer may instead pass `--decision REJECTED`. Approval rechecks required CSV contracts, primary keys and cross-file relationships (or validates the recorded full-snapshot relationship check for deltas), run metadata, and the successful run log. For incremental batches it commits candidate row-hash state and advances the watermark only after that approval; rejection discards candidate state without changing the previous watermark. The acceptance record and manifest are updated, and only an approved decision emits the handover marker. A final human decision is immutable; if the package needs correction, rerun extraction rather than rewriting an accepted batch. Critical extraction/validation failures remain unhanded and may be retried after the underlying problem is fixed.

## 7.6 Validation Summary

| Validation Summary | Expected Result |
|---|---|
| `products_materials` table validation | PASS |
| `inventory` table validation | PASS |
| `orders` table validation | PASS |
| `order_items` table validation | PASS |
| `stock_movements` table validation | PASS |
| Required columns and identifiers validation | PASS |
| Primary key uniqueness validation | PASS |
| Record count validation | PASS |
| Extraction completeness validation | PASS |
| CSV output file validation | PASS |
| **Overall Extraction** | **APPROVED** |

The expected results above describe the conditions required for successful extraction; they are not a claim that a live or client-derived extraction passed. Actual validation and acceptance results must be read from that run's `acceptance.json` and restricted run log. If any critical check fails or a non-critical warning requires investigation, the overall decision must follow Section 7.5.

The validation checks, decision handling, and handover procedures are implemented in the extraction, contract-validation, incremental-runner, and acceptance modules. Their current synthetic verification is documented in the project README and Data Load checkpoint; it does not establish client-data correctness or production acceptance.

# 8. Common Extraction Problems and Mitigation

The extraction process may encounter technical problems when retrieving data from the SmartStock PostgreSQL database and generating CSV output files. The following problems, possible causes, impacts, and proposed solutions are identified to help maintain the completeness and reliability of the extracted data.

## 8.1 Common Extraction Problems

| Problem Description | Possible Cause | Impact on the Extraction Process | Proposed Solution or Mitigation |
|---|---|---|---|
| Database Connection Failure | Incorrect database credentials, unavailable PostgreSQL server, or network connectivity problems. | The Python script cannot access the source database, preventing data extraction. | Verify the database connection settings, credentials, server availability, and network connection before rerunning the extraction. |
| Missing Source Table or Column | A required table or column has been renamed, removed, or changed in the SmartStock database. | The extraction query may fail or retrieve incomplete data, preventing successful validation. | Validate the required tables and columns before extraction. Record the error and update the extraction script and documentation when an approved schema change occurs. |
| Incorrect or Incomplete Incremental Extraction | The prior hash state is missing/stale, a source primary key is unstable, or the source changes are not yet visible in the selected PostgreSQL snapshot. | New/changed rows or deletion tombstones may not be represented correctly in the emitted delta; changes absent from PostgreSQL are outside the extraction's visibility. | Verify the committed watermark and hash state, stable key contract, repeatable-read snapshot, and per-table scanned/emitted/deleted counts. If control state is damaged, stop incremental publication and perform an authorized baseline recovery; do not substitute a business-date filter because the source has no verified row-modified timestamp. |
| Duplicate Records in Extracted Data | The source snapshot contains duplicate primary keys, or the incremental control-state/hash comparison is corrupted or inconsistent. | Duplicate keys can invalidate the batch contract; inconsistent state can misclassify changes or deletion tombstones. | Require primary-key uniqueness validation, verify the committed watermark and per-table scanned/emitted/deleted counts, and stop publication if control state is uncertain. Use an authorized full-baseline recovery; do not model this as overlapping date windows. |
| CSV Output Generation Failure | The output directory is unavailable, the Python process lacks write permission, or an error occurs while writing the file. | One or more required CSV files may be missing, incomplete, or unreadable. | Verify the output directory and write permissions. Regenerate the affected files and confirm that they are readable before proceeding to the Transformation Stage. |
| Data Type or Format Inconsistency | Source values do not match the documented schema, or date, timestamp, and numeric values are exported in inconsistent formats. | The extracted output may fail validation or cause parsing problems during the Transformation Stage. | Check source data types and CSV output formats. Record unexpected differences, review their effects, and resolve critical issues before approving the extraction. |
| Extraction Interruption | The Python process stops unexpectedly, the database connection is lost, or the extraction encounters an unhandled error. | The extraction may stop before all required records are retrieved or output files are completed. | Record the error in the extraction log, verify which outputs are incomplete, and rerun the extraction after resolving the cause. Do not hand over incomplete data. |

## 8.2 Problem Handling and Recovery

When an extraction problem occurs, the Python process should record the error and the affected source table or output file in the extraction log whenever possible. The team must determine whether the issue can be resolved by correcting the connection settings, reviewing the extraction query or primary-key/content-hash state, recovering the prior successful watermark, or regenerating the output file. Do not substitute a business-date cutoff for the implemented content comparison.

After resolving the problem, the affected extraction must be repeated when necessary. The required validation checks must be performed again before the extracted data is approved for the Transformation Stage. Data affected by unresolved critical problems must not proceed to the next stage.

## Expected Output

The expected output of the Extraction Stage is a set of CSV files containing the required data from the SmartStock PostgreSQL database, specifically from the `products_materials`, `inventory`, `orders`, `order_items`, and `stock_movements` tables.

The extraction process follows the daily content-hash method using Python and SQL queries. The extracted data undergoes validation of required fields, primary-key uniqueness, per-table scanned/emitted/deleted reconciliation, and the prior successful hash-state relationship; these checks do not prove that an external source delivered all changes. Extraction metadata, validation results, and logs support monitoring, troubleshooting, and recovery.

Once the required validation checks are satisfied, the extracted CSV files, together with their metadata, validation results, and logs, will be prepared for handover to the Transformation Stage.

The Extraction Stage will preserve the original source data without performing data cleaning, standardization, or business transformations. These operations will be handled separately in the Transformation Stage.