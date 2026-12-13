# Stage 3: Data Load Documentation

**Project:** SmartStock: An Inventory and Delivery Tracking System with AI-Assisted Analytics for Glassram Glass and Aluminum Supply

**Pipeline Stage:** Stage 3 – Data Load

**Documentation Status:** The transactional loader, approved-handover checks, target schema validation, row-level audit references, critical post-load checks, code-version logging, reconciliation, duplicate-batch handling, transient database retries, caller-configured storage-capacity enforcement, private per-attempt JSON logs, and explicit empty-output review gate are implemented and covered by unit tests. Stage 2/3 scheduling, load-duration warning/abort behavior, retention automation, client-data operation, and formal Stage 3 acceptance remain unverified.

## Rubric remediation checkpoint — 2026-12-13

Stage 3 requires an explicit owner-only `--log-dir`, at least one host-visible `--storage-check-path` for PostgreSQL data/WAL storage, and a positive `--minimum-free-bytes` value. Before connecting to PostgreSQL, it measures free space on the approved handover directory, every supplied target-storage path, and the private load-log directory. The threshold is enforced uniformly and remains caller-supplied. Every attempt writes an owner-only JSON log (`0700` directory, `0600` file) with run/batch lineage, timestamps, code version, per-table count reconciliation, storage results, safe error code/message, and affected tables; the existing PostgreSQL audit remains authoritative for durable warehouse outcome and row-level references. Connection/preflight failures are therefore locally logged even when the database cannot be reached. Stage 3 now reconciles complete snapshots by updating matched keys, inserting only new keys, and deleting absent keys.

Verification on the current local branch: **138 unit tests passed**; compileall and `git diff --check` passed. Both PostgreSQL E2E scripts passed with synthetic fixtures using uniquely named disposable databases, verified cleanup, and a 64 MiB test storage reserve. The Stage 1→Stage 2→Stage 3 run read back all nine target counts/values; the loader E2E additionally proved stale-key deletion, matched-key update without INSERT, new-key INSERT, audit counts, and rollback preservation. No client-data operation or deployment is claimed; this local follow-up has no CI run.

## Implementation checkpoint — 2026-12-11

`db/warehouse_schema.sql` creates the two schemas and nine documented warehouse tables with their keys, foreign keys, checks, and supporting indexes. Its audit-table additions are idempotent for existing schema deployments.
`smartstock_pipeline/load_pipeline.py` accepts only a checksum-verified, approved, full-cumulative nine-file handover; it stages through PostgreSQL COPY, validates rows and references, replaces the snapshot in dependency order, and runs critical row-count, key, relationship, required-value, amount, and quantity checks before commit. The per-dataset reconciliation checks row counts and business-column values. Audit records include code version and, for each table, received/loaded/rejected/unprocessed/rolled-back counts. The report stores row identifiers/source locators and reason codes without rejected cell values.

Verification on 2026-12-11: 109 unit tests passed, including the regression test that independently rejects stale source or transformation watermarks. `python -m compileall -q smartstock_pipeline scripts tests` and `git diff --check` passed. The synthetic PostgreSQL loader E2E passed, including snapshot commit, duplicate skip, changed-checksum rejection, FK/typed-COPY rejection-reference redaction, preservation of the prior snapshot, legacy schema migration, fail-closed handling for legacy committed batches without timestamp watermarks, acceptance of a newer cumulative snapshot, and rejection of an older snapshot without changing warehouse state. The PostgreSQL Stage 1 E2E passed with the actual extracted baseline package handed to Stage 2, then Stage 3 loaded and read back all nine datasets with counts reconciled against the Stage 2 manifest. A separate synthetic full handoff also confirmed exact preservation of quantity `1.25`, demand `1.25`, line amount `12.50`, and source order/sales total `12.5000`, with a SUCCESS audit. These tests verify synthetic behavior only—not client-data correctness, an approved schedule/storage threshold, production operation, or business acceptance.

## Objective

The objective of this stage is to load the approved transformed SmartStock datasets into a PostgreSQL reporting schema and verify their completeness, accuracy, and traceability. The loaded datasets will support inventory monitoring, sales and transaction analysis, product demand analysis, and stock movement reporting.

This stage uses manually invoked batch processing only; no Stage 2 or Stage 3 scheduler is configured. It does not perform extraction, data cleaning, business transformations, or real-time loading.

## 1. Load Source and Target Specification

### 1.1 Load Input

The Load Stage receives only the approved datasets produced by the Transformation Stage. The transformed CSV files must be accompanied by metadata containing the transformation run ID, batch ID, batch window, record counts, checksums, and validation results.

| Transformed File | Target Table |
| --- | --- |
| dim_product.csv | warehouse.dim_product |
| dim_order.csv | warehouse.dim_order |
| fact_order_item.csv | warehouse.fact_order_item |
| fact_inventory_snapshot.csv | warehouse.fact_inventory_snapshot |
| fact_stock_movement.csv | warehouse.fact_stock_movement |
| agg_monthly_product_demand.csv | warehouse.agg_monthly_product_demand |
| agg_monthly_order_sales.csv | warehouse.agg_monthly_order_sales |
| agg_monthly_product_movement.csv | warehouse.agg_monthly_product_movement |
| agg_annual_stock_in.csv | warehouse.agg_annual_stock_in |

**Proposed Input Location:** `pipeline/handover/transformation/<transformation_run_id>/`

The actual input files must be identified through the approved Transformation Stage output manifest.

| Batch Identifier | Specification / Example |
| --- | --- |
| Transformation Run ID | TRF-20261009-001 |
| Extraction Run ID | RUN-<uuid> |
| Batch ID | BATCH-20261009 |
| Batch Window | Inherited from the Extraction Stage |
| Handover Status | APPROVED |
| Snapshot Type | FULL_CUMULATIVE |

The Transformation Stage must provide a complete cumulative snapshot of all nine datasets, including updated historical aggregates and source deletions. Incremental-only datasets must not be loaded using the full-refresh strategy.

The Load Stage must not re-extract or re-transform data.

### 1.2 Target System

| Item | Specification |
| --- | --- |
| Target System | SmartStock Analytics Warehouse |
| Purpose | Store validated analytical datasets for reporting, dashboards, and business analysis |
| Database Management System | PostgreSQL |
| Target Database | smartstock_pipeline |
| Target Schema | warehouse |
| Audit Schema | pipeline_audit |
| Processing Type | Batch Processing |

The target database is dedicated to the SmartStock Pipeline and is separate from the operational database of the SmartStock application.

### 1.3 Load Method

| Item | Specification |
| --- | --- |
| Load Technology | Python and PostgreSQL SQL |
| Implemented Load Script | `python -m smartstock_pipeline.load_pipeline` |
| Load Frequency | Operator-triggered for each approved cumulative Stage 2 package; the CLI is manually invoked |
| Load Schedule | Once per each complete cumulative Stage 2 package marked `APPROVED`; a designated operator supplies the host-visible PostgreSQL data/WAL paths, the owner-approved minimum-free-space reserve, and the private log directory. No calendar schedule or automated Stage 3 scheduler is configured. |
| Load Method | Bulk staging with PostgreSQL COPY, then SQL delete/update/insert reconciliation |
| Write Strategy | Full cumulative snapshot reconciliation; matched rows are updated, new keys inserted, and keys absent from the snapshot deleted |
| Expected Record Count | Based on the approved Transformation Stage metadata |
| Operational Runtime Target | 30-minute target is a planning value only; duration warning/abort behavior is not implemented |

The intended Stage 3 cadence is manual: run once for each approved complete cumulative Stage 2 package. The loader enforces a caller-supplied free-space reserve but does not choose or approve that reserve. No fixed clock time, maintenance window, or automated Stage 3 schedule was provided; use an operations-authorized execution period if one is defined for the deployment. This is a package-triggered manual procedure, not evidence of a production schedule or acceptance.

The transformed datasets are first loaded into temporary staging tables for validation before being written to the target tables. All target changes are performed within a single database transaction.

### 1.4 Load Scope and Order

The tables must be loaded according to their dependencies. Dimension tables are loaded before fact tables and aggregate tables.

| Load Order | Target Table | Dependency |
| --- | --- | --- |
| 1 | dim_product | None |
| 2 | dim_order | None |
| 3 | fact_order_item | dim_product, dim_order |
| 4 | fact_inventory_snapshot | dim_product |
| 5 | fact_stock_movement | dim_product |
| 6 | agg_monthly_product_demand | dim_product |
| 7 | agg_monthly_order_sales | None |
| 8 | agg_monthly_product_movement | dim_product |
| 9 | agg_annual_stock_in | dim_product |

The expected number of records for each batch must match the record counts provided in the approved Transformation Stage handover, including valid zero-row datasets.

### 1.5 Limitations and Assumptions

- Only approved transformed datasets are accepted for loading.
- The Transformation Stage must provide a complete cumulative snapshot of all nine datasets.
- The target database must be available before loading begins.
- The proposed database role, `smartstock_loader`, must have the required SELECT, INSERT, UPDATE, DELETE, temporary table, and audit logging privileges.
- The loader must not have administrative privileges or write access to the operational source database.
- Database credentials must be stored securely using environment variables and must not be included in the repository.
- Loading may be affected by database connection failures, storage limitations, database locks, or large data volumes.
- Stage 3 is manually run once for each approved Stage 2 package; no fixed clock time, maintenance window, or automated scheduler was specified.
- Missing transformed files must not be treated as empty datasets.
- Inventory snapshots and stock movements may contain zero records when the source dataset does not provide the necessary information.
- Annual stock-in quantities must not automatically be interpreted as supplier purchases.
- Data types and numerical precision must match the approved Transformation Stage data contract. Incompatible values must be rejected rather than silently converted.

## 2. Target Tables and Column Specification

The target tables are based on the approved output datasets identified in the Transformation Stage. These tables support inventory monitoring, sales analysis, product demand analysis, and stock movement reporting.

### 2.1 Target Table Overview

| Table Name | Table Type | Primary Key | Foreign Keys | Purpose |
| --- | --- | --- | --- | --- |
| dim_product | Dimension | product_id | None | Stores product information and attributes for inventory and sales analysis. |
| dim_order | Dimension | order_id | None | Stores order information, dates, statuses, and reported transaction amounts. |
| fact_order_item | Fact | order_item_id | order_id, product_id | Stores individual order items, quantities, and transaction values. |
| fact_inventory_snapshot | Fact | inventory_id | product_id | Stores the latest available inventory quantities and stock levels. |
| fact_stock_movement | Fact | movement_id | product_id | Stores recorded inward and outward stock movements. |
| agg_monthly_product_demand | Aggregate | order_month, product_id | product_id | Stores monthly product demand and movement classification. |
| agg_monthly_order_sales | Aggregate | order_month | None | Stores monthly sales amounts and order counts. |
| agg_monthly_product_movement | Aggregate | movement_month, product_id | product_id | Stores monthly inward and outward product quantities. |
| agg_annual_stock_in | Aggregate | movement_year, product_id | product_id | Stores annual inward stock quantities. |

### Warehouse relationship diagram

The diagram below represents only primary-key and foreign-key relationships declared in `db/warehouse_schema.sql`. It includes the loader audit tables separately. `batch_id` is lineage metadata, not a declared foreign key; `customer_id` is an external related identifier because no customer dimension is present. The column-by-column definitions remain in Section 2.2.

```mermaid
erDiagram
    dim_product ||--o{ fact_order_item : product_id
    dim_order ||--o{ fact_order_item : order_id
    dim_product ||--o{ fact_inventory_snapshot : product_id
    dim_product ||--o{ fact_stock_movement : product_id
    dim_product ||--o{ agg_monthly_product_demand : product_id
    dim_product ||--o{ agg_monthly_product_movement : product_id
    dim_product ||--o{ agg_annual_stock_in : product_id
    load_runs ||--o{ load_table_log : load_run_id
    load_runs ||--o| committed_batches : load_run_id
```

### 2.2 Column Specifications

#### dim_product

| Column Name | Data Type | Constraint |
| --- | --- | --- |
| product_id | INTEGER | PRIMARY KEY, NOT NULL |
| product_name | VARCHAR | NOT NULL, nonblank |
| category | VARCHAR | Nullable |
| unit_price | DECIMAL(12,2) | NOT NULL, CHECK >= 0 |
| reorder_level | INTEGER | Nullable, CHECK >= 0 |
| product_status | VARCHAR | Nullable |
| updated_at | TIMESTAMP | Nullable |
| batch_id | TEXT | NOT NULL |
| loaded_at | TIMESTAMPTZ | NOT NULL, DEFAULT CURRENT_TIMESTAMP |

**Reason for Inclusion:** Provides product reference information required by inventory, sales, demand, and stock movement datasets.

#### dim_order

| Column Name | Data Type | Constraint |
| --- | --- | --- |
| order_id | INTEGER | PRIMARY KEY, NOT NULL |
| customer_id | INTEGER | Nullable |
| order_date | DATE | NOT NULL |
| order_status | VARCHAR | NOT NULL |
| reported_total_amount | NUMERIC | Nullable, CHECK >= 0; preserves source precision |
| batch_id | TEXT | NOT NULL |
| loaded_at | TIMESTAMPTZ | NOT NULL, DEFAULT CURRENT_TIMESTAMP |

**Reason for Inclusion:** Provides order-level information required for transaction reporting and order-item analysis.

#### fact_order_item

| Column Name | Data Type | Constraint |
| --- | --- | --- |
| order_item_id | INTEGER | PRIMARY KEY, NOT NULL |
| order_id | INTEGER | FOREIGN KEY, NOT NULL |
| product_id | INTEGER | FOREIGN KEY, NOT NULL |
| order_date | DATE | NOT NULL |
| order_status | VARCHAR | NOT NULL |
| quantity | NUMERIC | NOT NULL, CHECK > 0; preserves source precision |
| unit_price | DECIMAL(12,2) | NOT NULL, CHECK >= 0 |
| line_amount | DECIMAL(12,2) | NOT NULL, CHECK >= 0 |
| batch_id | TEXT | NOT NULL |
| loaded_at | TIMESTAMPTZ | NOT NULL, DEFAULT CURRENT_TIMESTAMP |

**Foreign Key Relationships:**

- order_id references dim_order(order_id).
- product_id references dim_product(product_id).

**Reason for Inclusion:** Supports item-level sales analysis, product demand monitoring, and transaction reporting.

#### fact_inventory_snapshot

| Column Name | Data Type | Constraint |
| --- | --- | --- |
| inventory_id | INTEGER | PRIMARY KEY, NOT NULL |
| product_id | INTEGER | FOREIGN KEY, NOT NULL |
| quantity_on_hand | INTEGER | NOT NULL, CHECK >= 0 |
| reorder_level | INTEGER | Nullable, CHECK >= 0 |
| last_updated | TIMESTAMP | Nullable |
| stock_level | VARCHAR | Nullable |
| batch_id | TEXT | NOT NULL |
| loaded_at | TIMESTAMPTZ | NOT NULL, DEFAULT CURRENT_TIMESTAMP |

**Foreign Key Relationship:**

- product_id references dim_product(product_id).

**Reason for Inclusion:** Provides the latest available inventory state for monitoring stock availability and stock levels.

#### fact_stock_movement

| Column Name | Data Type | Constraint |
| --- | --- | --- |
| movement_id | INTEGER | PRIMARY KEY, NOT NULL |
| product_id | INTEGER | FOREIGN KEY, NOT NULL |
| movement_date | TIMESTAMP | NOT NULL |
| movement_month | CHAR(7) | NOT NULL, YYYY-MM |
| movement_year | INTEGER | NOT NULL |
| movement_direction | VARCHAR | NOT NULL, IN or OUT |
| quantity | INTEGER | NOT NULL, CHECK > 0 |
| reference_id | INTEGER | Nullable |
| batch_id | TEXT | NOT NULL |
| loaded_at | TIMESTAMPTZ | NOT NULL, DEFAULT CURRENT_TIMESTAMP |

**Foreign Key Relationship:**

- product_id references dim_product(product_id).

**Reason for Inclusion:** Supports the analysis of recorded incoming and outgoing inventory movements.

#### agg_monthly_product_demand

| Column Name | Data Type | Constraint |
| --- | --- | --- |
| order_month | CHAR(7) | NOT NULL, YYYY-MM |
| product_id | INTEGER | FOREIGN KEY, NOT NULL |
| quantity_sold | NUMERIC | NOT NULL, CHECK >= 0; preserves fractional demand |
| movement_class | VARCHAR | Nullable |
| batch_id | TEXT | NOT NULL |
| loaded_at | TIMESTAMPTZ | NOT NULL, DEFAULT CURRENT_TIMESTAMP |

**Composite Primary Key:** order_month, product_id

**Foreign Key Relationship:**

- product_id references dim_product(product_id).

**Reason for Inclusion:** Provides monthly historical product demand and movement classification for downstream business analysis and forecasting.

#### agg_monthly_order_sales

| Column Name | Data Type | Constraint |
| --- | --- | --- |
| order_month | CHAR(7) | PRIMARY KEY, NOT NULL, YYYY-MM |
| order_count | INTEGER | NOT NULL, CHECK >= 0 |
| sales_amount | NUMERIC | NOT NULL, CHECK >= 0; preserves source order-total precision |
| batch_id | TEXT | NOT NULL |
| loaded_at | TIMESTAMPTZ | NOT NULL, DEFAULT CURRENT_TIMESTAMP |

**Reason for Inclusion:** Supports the analysis of monthly sales performance and transaction trends.

#### agg_monthly_product_movement

| Column Name | Data Type | Constraint |
| --- | --- | --- |
| movement_month | CHAR(7) | NOT NULL, YYYY-MM |
| product_id | INTEGER | FOREIGN KEY, NOT NULL |
| quantity_in | INTEGER | NOT NULL, CHECK >= 0 |
| quantity_out | INTEGER | NOT NULL, CHECK >= 0 |
| batch_id | TEXT | NOT NULL |
| loaded_at | TIMESTAMPTZ | NOT NULL, DEFAULT CURRENT_TIMESTAMP |

**Composite Primary Key:** movement_month, product_id

**Foreign Key Relationship:**

- product_id references dim_product(product_id).

**Reason for Inclusion:** Supports monthly monitoring of incoming and outgoing product quantities.

#### agg_annual_stock_in

| Column Name | Data Type | Constraint |
| --- | --- | --- |
| movement_year | INTEGER | NOT NULL |
| product_id | INTEGER | FOREIGN KEY, NOT NULL |
| quantity_in | INTEGER | NOT NULL, CHECK >= 0 |
| batch_id | TEXT | NOT NULL |
| loaded_at | TIMESTAMPTZ | NOT NULL, DEFAULT CURRENT_TIMESTAMP |

**Composite Primary Key:** movement_year, product_id

**Foreign Key Relationship:**

- product_id references dim_product(product_id).

**Reason for Inclusion:** Provides an annual summary of recorded inward material quantities for inventory planning.

### 2.3 Indexes and Partitions

PostgreSQL automatically creates unique indexes for primary keys. Additional indexes are proposed for frequently accessed foreign keys and reporting columns.

| Table | Proposed Index |
| --- | --- |
| fact_order_item | order_id, product_id, order_date |
| fact_inventory_snapshot | product_id |
| fact_stock_movement | product_id, movement_date |
| agg_monthly_product_demand | product_id |
| agg_monthly_product_movement | product_id |
| agg_annual_stock_in | product_id |
| All target tables | batch_id |

Table partitioning is not initially required because the actual analytical data volume must first be evaluated.

### 2.4 Match Keys, Batch Identification, and History

The primary keys and composite primary keys serve as the match keys of the target tables.

The batch_id column identifies the batch responsible for loading the current target records, while loaded_at records the loading timestamp.

The dimension tables follow an SCD Type 1-style strategy, where previous attribute values are replaced by the latest approved values.

SCD Type 2 is not implemented. Therefore, effective_from, effective_to, and is_current columns are not required.

The inventory snapshot table represents the latest available inventory state rather than a history of daily inventory snapshots.

**Delete/soft-delete behavior:** Soft deletes are not implemented in the warehouse. Stage 1 emits source deletion tombstones, Stage 2 applies them to its cumulative state, and the approved full-cumulative package omits removed source keys. Stage 3 reconciles the target to that package and physically removes keys absent from it; there is no `is_deleted`/`deleted_at` marker or retained deleted-row history. SCD Type 2 and soft-delete history require an approved retention/history requirement and a versioned schema change before implementation.

The implementation validates each incoming dataset against the declared Stage 2 contract before writing. Before a client or production deployment, the owner must separately confirm that this contract is the approved source/business contract; current passing tests use synthetic fixtures and do not provide that confirmation.

## 3. Load Strategy and Rules

### 3.1 Load Type and Write Logic

The SmartStock Pipeline uses incremental extraction in Stage 1. Stage 3 accepts only complete cumulative snapshots and reconciles the target to that complete approved state; it does not insert unchanged existing keys again.

This strategy also prevents outdated records and historical aggregates from remaining in the target database after upstream corrections or deletions.

| Target Table | Load Type | Write Logic | Match Key | On Failure |
| --- | --- | --- | --- | --- |
| dim_product | Full | Delete absent keys; update matched rows in place (Type 1); insert only new keys | product_id | Roll back batch |
| dim_order | Full | Delete absent keys; update matched rows in place (Type 1); insert only new keys | order_id | Roll back batch |
| fact_order_item | Full | Delete absent keys; update matched rows in place; insert only new keys | order_item_id | Roll back batch |
| fact_inventory_snapshot | Full | Delete absent keys; update matched rows in place; insert only new keys | inventory_id | Roll back batch |
| fact_stock_movement | Full | Delete absent keys; update matched rows in place; insert only new keys | movement_id | Roll back batch |
| agg_monthly_product_demand | Full | Delete absent keys; update matched rows in place; insert only new keys | order_month, product_id | Roll back batch |
| agg_monthly_order_sales | Full | Delete absent keys; update matched rows in place; insert only new keys | order_month | Roll back batch |
| agg_monthly_product_movement | Full | Delete absent keys; update matched rows in place; insert only new keys | movement_month, product_id | Roll back batch |
| agg_annual_stock_in | Full | Delete absent keys; update matched rows in place; insert only new keys | movement_year, product_id | Roll back batch |

All approved transformed records are loaded into temporary staging tables before the target is reconciled. Existing keys are excluded from the INSERT statement; matched rows are updated in place, and only keys absent from the target are eligible for insertion.

Match keys are used to identify new, updated, unchanged, and deleted records relative to the previous accepted snapshot.

### 3.2 Handling of Changing Data

| Condition | Handling Rule |
| --- | --- |
| New records | Include the new records in the approved snapshot and load them into the target tables. |
| Existing records | Identify by the table's declared primary/composite key, update the matched row in place, and exclude it from INSERT. |
| Unchanged business values | Keep the same business values while refreshing `batch_id` and `loaded_at` to the latest reconciled snapshot. |
| Updated records | Replace previous values with the latest approved transformed values. |
| Deleted records | Remove records that are no longer present in the complete approved snapshot. |
| Inactive records | Preserve the product or order status provided by the Transformation Stage. |
| Late-arriving records | Load the corrected records and historical aggregates prepared by the Transformation Stage. |
| Schema mismatch | Reject incompatible schemas and notify the project team. |
| Missing dimension records | Reject the batch and request correction from the Transformation Stage. |

The Load Stage must not modify business values, perform new data cleaning, or recalculate analytical measures.

### 3.3 Load Order and Dependencies

The loading process follows the sequence below:

1. Validate the approved Transformation Stage handover.
2. Load the transformed datasets into temporary staging tables.
3. Validate the staged records and their relationships.
4. Delete target keys absent from the complete snapshot, in reverse dependency order.
5. Update matched dimension keys and insert only new dimension keys.
6. Update matched fact keys and insert only new fact keys.
7. Update matched aggregate keys and insert only new aggregate keys.
8. Perform post-load validation and reconciliation against all staged business values.
9. Commit the transaction and mark the batch as complete.

Dimension tables must be loaded before dependent fact and aggregate tables to prevent foreign key violations.

### 3.4 Transaction and Rollback Handling

All target table changes must be performed within a single PostgreSQL database transaction.

A database advisory lock must prevent multiple loaders from replacing the warehouse simultaneously.

If any critical validation check or SQL operation fails, the entire transaction must be rolled back. The previous successfully loaded dataset must remain available in the target database.

The failure details must be recorded separately in the load logs after rollback.

### 3.5 Rerun and Idempotency

Each successful batch is identified by a unique batch ID and manifest checksum recorded in the committed-batch registry.

- A batch that has already been successfully loaded with the same checksum must be skipped.
- A failed batch may be rerun using the same approved transformed files and a new load run ID.
- Full snapshot reconciliation prevents duplicate records and inflated analytical totals while preserving the exact staged snapshot.
- An older batch must not overwrite a newer successfully loaded batch.
- A modified handover for an already successful batch requires a new approved correction batch ID.
- If the database connection fails during commit, the committed-batch registry must be checked before retrying.

These rules ensure that repeated execution of the same batch does not create duplicate data or inconsistent reporting results.

## 4. Pre-Load Validation Checks

Pre-load validation ensures that the target database and approved transformed datasets are ready before the loading process begins. These checks prevent incomplete, invalid, incompatible, or duplicate batches from being written to the target database.

| Check ID | Check Name | Target | Purpose | Validation Criteria | Severity |
| --- | --- | --- | --- | --- | --- |
| L-PRE-01 | Target Connection | PostgreSQL database | Ensure the target database is available | Database connection and SELECT 1 succeed within 10 seconds | Critical |
| L-PRE-02 | Write Permissions | Loader account | Ensure authorized database access | Required SELECT, INSERT, UPDATE, DELETE, temporary table, and audit permissions are available | Critical |
| L-PRE-03 | Schema Match | All target tables and CSV files | Prevent incompatible column and data type errors | Required columns, keys, data types, and schema versions match the approved contract | Critical |
| L-PRE-04 | Handover Status | Transformation metadata | Ensure only approved data is loaded | Handover status is APPROVED and batch lineage matches | Critical |
| L-PRE-05 | Handover Completeness | Transformed CSV files | Prevent incomplete snapshot loading | All nine files are present, declared cumulative, and match their checksums | Critical |
| L-PRE-06 | Input Record Count | CSV files and manifest | Detect missing or additional records | Actual record counts equal the approved transformation output counts | Critical |
| L-PRE-07 | Available Storage | Handover staging, supplied target data/WAL paths, and local load-log filesystem | Prevent storage-related failures before connecting to the target | Require at least one existing target `--storage-check-path` and a positive `--minimum-free-bytes`; measure free bytes on every checked path; each must meet the same caller-supplied reserve. The check report records filesystem role, available bytes, required bytes, and result without storing absolute paths. | Critical — enforced; reserve value remains operator-owned |
| L-PRE-08 | Duplicate Batch and Snapshot Order Check | Committed-batch registry | Prevent duplicate loads and stale full-snapshot application | An identical committed batch/checksum is skipped; changed content under an existing batch ID is rejected; a distinct snapshot must advance both the source `created_at` and Stage 2 transformation `created_at` watermarks. Legacy committed batches without those timestamps fail closed until reviewed and resolved. | Critical |
| L-PRE-09 | Key and Required Field Check | Staged datasets | Prevent duplicate keys and missing required values | Duplicate keys and required null values equal zero | Critical |
| L-PRE-10 | Parent Record Check | Dimension, fact, and aggregate datasets | Prevent foreign key violations | All required foreign keys have corresponding dimension records | Critical |
| L-PRE-11 | Unexpected Empty Dataset | All nine cumulative transformed datasets | Prevent unexplained zero-row output from being silently accepted | Stage 2 records the exact zero-row output list, reviewer, and note in the manifest and acceptance record; Stage 3 recomputes the list from CSV counts and requires an exact match before connecting/loading. Missing, stale, or mismatched evidence fails closed. | Critical; implemented |
| L-PRE-12 | Load Lock | PostgreSQL advisory lock | Prevent concurrent warehouse reconciliation | Exclusive loading lock is successfully acquired | Critical; implemented |

### 4.1 Pre-Load Validation Rules

- All critical validation checks must pass before target records are modified.
- If a critical check fails, the loading process must stop and the failure must be recorded.
- Non-critical warnings require manual review before publication.
- A valid zero-record dataset may be accepted only after its absence has been reviewed and documented in the approved transformation handover. Stage 2 places zero-row final outputs in `empty_output_datasets_needing_review`; without an exact reviewer acknowledgment it returns `MANUAL REVIEW`, publishes no ready marker, and does not advance cumulative state. Stage 3 verifies that the manifest and acceptance record agree with the actual CSV row counts before connecting to PostgreSQL.
- A missing file must be treated as a critical failure.
- A previously successful batch with an identical manifest checksum must be skipped instead of loaded again.
- A distinct batch whose source snapshot timestamp does not advance the latest committed full-snapshot watermark must be rejected before target reconciliation; a legacy committed row without a watermark blocks later application until an operator reviews the migration.
- L-PRE-07 fails closed when the caller omits target storage paths or a positive reserve, a path is unavailable/not a directory, free space cannot be measured, or any checked filesystem is below the reserve. The check is recorded in the private JSON attempt log and in `pipeline_audit.load_runs.validation_report` when the database connection is available. The deployment owner must supply an approved reserve; do not use the previously mentioned 20% proposal as an approved limit.

Only batches that satisfy the implemented programmatic critical pre-load requirements, including L-PRE-07 and L-PRE-11, may proceed. The code enforces only the explicit storage value supplied for that invocation; it does not establish that the reserve is adequate for production. Empty-dataset review confirms that the operator examined and documented the zero-row output; it does not assert that a particular table must contain records.

## 5. Post-Load Validation and Reconciliation

Post-load validation ensures that the records written to the target database are complete, accurate, and consistent with the approved transformed datasets.

All critical post-load checks must be performed within the same database transaction before the batch is committed and made available for reporting.

| Check ID | Check Name | Target | Purpose | Validation Criteria | Severity |
| --- | --- | --- | --- | --- | --- |
| L-POST-01 | Row Reconciliation | All nine target tables | Detect missing or additional records | For a committed load, received = loaded + rejected; rejected, unprocessed, and rolled-back counts are zero | Critical; implemented |
| L-POST-02 | Primary-Key Uniqueness | All primary and composite keys | Prevent duplicate records | Duplicate-key and null-key counts = 0 | Critical; implemented |
| L-POST-03 | Referential Integrity | Fact and aggregate tables | Prevent orphan records | Every non-null foreign key resolves to its declared dimension key | Critical; implemented |
| L-POST-04 | Required-Field Null Check | Required target columns | Ensure data completeness | Required null-row count = 0 | Critical; implemented |
| L-POST-05 | Amount Reconciliation | Reported order totals, line amounts, monthly sales | Verify monetary accuracy | Each loaded target sum equals the staged transformed-input sum | Critical; implemented |
| L-POST-06 | Quantity Reconciliation | Order, inventory, movement, and aggregate quantities | Verify quantity accuracy | Each loaded target sum equals the staged transformed-input sum | Critical; implemented |
| `L-POST-<dataset>` | Per-Dataset Row Count and Value Parity | Each of the nine target tables | Detect missing, additional, or altered business values | Target row count equals manifest count and both staged-vs-target set differences are empty | Critical; implemented |
| N/A (audit field) | Load-run status | `pipeline_audit.load_runs` | Preserve success/failure and sanitized diagnostic state | A run is marked successful only after all critical post-load checks pass; transaction failures roll back target changes and record failure separately | Implemented; no separate duration/error-budget check |
| N/A (not implemented) | Optional-field null rates | Nullable target columns | Detect unexpected missing optional values | No client-approved rate thresholds or warning gate are implemented | Not implemented |
| N/A (not implemented) | Duration warning/abort | Load execution time | Monitor/limit batch runtime | The 20-minute warning / 30-minute abort values are not enforced in code | Not implemented |

### 5.1 Record Reconciliation Rules

The following formulas are used to verify record completeness and consistency for each target table.

**Record Reconciliation:**

    Records Received = Records Loaded + Records Rejected

**Logical Load Reconciliation:**

    Records Loaded = Records Inserted + Records Updated + Records Unchanged

**Full Snapshot Reconciliation:**

    Target Record Count After Load = Records Loaded

**Target Record Count Reconciliation:**

    Target Count Before Load + Records Inserted - Records Deleted
    = Target Count After Load

Inserted, updated, unchanged, and deleted records are classified by comparing the complete staged snapshot with the prior target state. On each committed full snapshot, matched rows are updated in place (including the latest `batch_id` and `loaded_at`), only new keys are inserted, and target keys absent from the snapshot are deleted. This preserves the exact full-snapshot target while avoiding INSERT of existing keys.

Only records rejected during the Load Stage are counted as load rejections. Records already excluded or rejected during the Transformation Stage must not be counted again.

For interrupted or failed batches, rejected, unprocessed, and rolled-back records must be documented separately. Committed record counts are zero when the entire transaction is rolled back.

### 5.2 Aggregate Reconciliation

| Target Table | Validation Measure |
| --- | --- |
| dim_order | SUM(reported_total_amount) |
| fact_order_item | SUM(quantity), SUM(line_amount) |
| fact_inventory_snapshot | SUM(quantity_on_hand) |
| fact_stock_movement | SUM(quantity) |
| agg_monthly_product_demand | SUM(quantity_sold) |
| agg_monthly_order_sales | SUM(order_count), SUM(sales_amount) |
| agg_monthly_product_movement | SUM(quantity_in), SUM(quantity_out) |
| agg_annual_stock_in | SUM(quantity_in) |

Each aggregate measure must be compared with its corresponding approved transformed input. Monetary comparisons must preserve decimal precision.

Reported order totals and order-item line amounts must be reconciled separately because they are not necessarily equivalent.

### 5.3 Validation Handling

If any critical post-load validation check fails, the entire batch must be rolled back and marked as rejected.

If a non-critical warning occurs, the batch must be held for manual review before publication.

No additional data cleaning or business transformation must be performed during the Load Stage. Identified issues must be reported to the appropriate stage for correction.

**Actual Validation Results:** The current local unit suite passed 138 tests; `compileall` and `git diff --check` passed. On the current branch, both PostgreSQL E2E scripts passed using synthetic fixtures and unique disposable databases, and both verified cleanup. The Stage 1 E2E carried the extracted baseline through Stage 2 and Stage 3 and read back all nine target counts; the loader E2E also verified matched-key updates, new-only inserts, stale-key deletion, timestamp-watermark behavior, sanitized rejection audits, and rollback preservation. Earlier 2026-12-11 checks remain historical and are not substituted for the current-branch results. These runs are synthetic verification, not a substitute for actual source facts or team-role evidence.

## 6. Load Metadata and Log Specification

Load metadata and logs are maintained to monitor the loading process, track batch execution, identify errors, and support auditing, troubleshooting, data lineage, and recovery.

The Load Stage records one summary for each execution and detailed metadata for each target table.

### 6.1 Implemented Audit Fields

The tables below list the fields actually written by the loader; design-only fields are not implied to exist.

| Table | Implemented field | Purpose |
| --- | --- | --- |
| `pipeline_audit.load_runs` | `load_run_id`, `batch_id`, `transformation_run_id` | Unique attempt ID, source batch, and Stage 2 lineage |
| `pipeline_audit.load_runs` | `manifest_sha256`, `code_version` | Input-package identity and executing Git revision/release identifier |
| `pipeline_audit.load_runs` | `status`, `started_at`, `ended_at`, `duration_ms` | Attempt lifecycle and elapsed time |
| `pipeline_audit.load_runs` | `validation_report` | JSON check IDs, severities, results, row references, and reconciliation details |
| `pipeline_audit.load_runs` | `error_code`, `error_message` | Sanitized failure classification and generic message; no raw driver exception or cell values |
| `pipeline_audit.load_table_log` | `table_name`, `records_received`, `records_loaded`, `records_rejected`, `records_unprocessed`, `records_rolled_back` | Per-table count reconciliation, including failure and rollback outcomes |
| `pipeline_audit.load_table_log` | `records_inserted`, `records_updated`, `records_deleted`, `status` | Per-table change counts and outcome |
| `pipeline_audit.committed_batches` | `batch_id`, `manifest_sha256`, `transformation_run_id`, `load_run_id`, `committed_at` | Idempotency guard and committed-batch lineage |
| `pipeline_audit.committed_batches` | `source_snapshot_created_at`, `transformation_created_at` | Monotonic full-snapshot ordering watermark; old rows without a watermark block application until reviewed |

`SMARTSTOCK_PIPELINE_CODE_VERSION` overrides automatic version detection; otherwise the loader records the repository commit and appends `-dirty` when the working tree is modified. If neither source is available, the value is `unknown`, which is not suitable as a production release identifier. Apply `db/warehouse_schema.sql` to migrate the audit tables before using the updated loader; the additive column migrations are idempotent.

Reviewer identity, review notes, explicit batch sequence, source schema version, acceptance-document identity, before/after table totals, attempt number, and optional-field null-rate thresholds are **not currently persisted/enforced**. The approved `acceptance.json` is verified before loading, but reviewer identity is not independently captured in the audit schema.


### 6.2 Log Storage

The following locations store load metadata and execution records in the current loader implementation.

| Log Type | Storage Location |
| --- | --- |
| Per-attempt execution log | Explicit caller-supplied `--log-dir`; one JSON file per load-run ID, owner-only directory (`0700`) and file (`0600`) |
| Load Run Metadata | `pipeline_audit.load_runs` |
| Per-Table Load Metadata | `pipeline_audit.load_table_log` |
| Committed Batch Registry | `pipeline_audit.committed_batches` |
| Validation Results | JSONB `validation_report` in `pipeline_audit.load_runs` |
| Rejected Record References | Value-free row references and reason codes in JSONB `validation_report`; raw rejected rows are not copied into audit storage |

Successful database audit metadata is committed with the target snapshot. A restricted local `STARTED` record is written before preflight; each failed attempt is finalized locally even when PostgreSQL is unavailable, and the final record includes safe counts/error classification plus any available storage measurements. After a successful database commit, the local record is finalized; if that final mirror write fails, the committed database audit remains authoritative and the CLI result includes a warning.

### 6.3 Uses of Load Metadata and Logs

| Use | Description |
| --- | --- |
| Monitoring | Tracks batch status, loading duration, and record counts. |
| Troubleshooting | Identifies failed validation checks, database errors, and loading interruptions. |
| Auditing | Provides evidence of batch execution, validation, and approval. |
| Data Lineage | Connects loaded records to their original transformation and extraction runs. |
| Recovery | Identifies the approved input datasets required to rerun a failed batch. |
| Duplicate Prevention | Identifies previously successful batches and prevents unnecessary reloading. |
| Performance Monitoring | Supports the evaluation of loading duration and resource requirements. |

Load metadata and logs must not contain database passwords, API keys, or unnecessary confidential client information.

## 7. Log Retention, Rejected Data, and Access

Load audit rows support monitoring and troubleshooting. Retention limits and cleanup automation are not implemented in this repository. Access must be restricted through PostgreSQL grants and host controls.

### 7.1 Log Retention and Storage

| Record Type | Retention Period | Storage Location | Justification |
| --- | --- | --- | --- |
| Operational Load Logs | Policy pending | Caller-supplied `--log-dir` | Files are private per-attempt JSON; no scheduled retention cleanup is implemented. |
| Detailed Validation and Audit Logs | Policy pending | `pipeline_audit` schema | Retention and archival require owner-approved policy. |
| Rejected Record References | Policy pending | JSONB `validation_report` in `pipeline_audit.load_runs` | Stores identifiers, source locators, codes, and timestamps only; no rejected cell values or row-quarantine files are retained. Access follows audit-schema grants. |
| Committed Batch Registry | Until an approved retention policy exists | `pipeline_audit.committed_batches` | Prevents same-batch duplicate loads. |
| Approved Transformation Files | Until recovery and retention requirements are satisfied | Restricted transformation handover directory | Supports recovery and rerunning of failed batches. |

Records involved in unresolved incidents, audits, or recovery activities must be retained beyond their normal retention period when necessary.

### 7.2 Rejected Data Management

The loader rejects the entire batch atomically and does not persist rejected cell values. For each detected row-level validation or typed-COPY data failure, the run's JSONB `validation_report` stores a sanitized record reference: `load_run_id`, target table, approved input file and record/line locator, available primary-key values, check/reason code, optional field and SQLSTATE, and rejection timestamp. The parent `load_runs` row supplies the transformation run ID and batch ID. These audit references are stored in the restricted PostgreSQL audit schema; no rejected-row data file or row-level quarantine table is created. Database/driver exception text and source cell values are not stored.

Each rejected record must include the following information:

- Load run ID (with transformation run ID and batch ID available through `load_runs`)
- Target table name and approved input filename
- Source data-record number or CSV source-line number
- Available record identifier or primary-key match key
- Check ID, rejection reason code, and optional field/error code
- Rejection timestamp

Rejected records must not be included in the published target database.

Issues involving invalid business values or incompatible transformed data must be returned to the Transformation Stage for correction and approval.

### 7.3 Access Permissions

| Role | Read Access | Write Access | Delete Access |
| --- | --- | --- | --- |
| Pipeline Loader | Required target and audit records | Target records and load logs | Target reconciliation only |
| Project Developer | Authorized logs and rejected records | Authorized maintenance activities | No |
| Database Administrator | Yes | Yes | Yes, subject to retention policies |
| Data Quality Reviewer | Validation logs and rejected records | Manual review decisions | No |
| Reporting User | Published warehouse tables only | No | No |

Database credentials and confidential client information must not be exposed in public repositories or unrestricted log files.

### 7.4 Archiving and Deletion Rules

- Logs and rejected records must not be deleted before their retention periods expire.
- Records required for ongoing troubleshooting, auditing, or recovery must remain available.
- Important audit records and approved handover metadata must be archived securely when necessary.
- Expired records may only be deleted by the designated administrator through an approved cleanup process.
- Logs, rejected records, and database backups must be stored outside the public GitHub repository.

### 7.5 Backup and Recovery

A PostgreSQL database backup must be created before the initial loading process, major schema changes, or major data refreshes when required.

The backup must include the corresponding warehouse and committed-batch registry information.

Ordinary loading failures are handled through transaction rollback, which preserves the previous accepted warehouse snapshot.

Database backups provide additional protection against database corruption, storage failure, or issues discovered after a successful commit.

## 8. Load Acceptance, Rollback, and Completion Rules

Load acceptance rules determine whether a batch can be marked as complete and made available for downstream reporting and analytics.

The acceptance decision is based on the results of pre-load validation, post-load validation, record reconciliation, and load execution.

### 8.1 Decision Rules

| Validation Condition | Acceptance Criteria | Acceptance Decision | Pipeline Action | Decision Type | Responsible Role |
| --- | --- | --- | --- | --- | --- |
| All validation checks pass | All critical checks pass, record counts reconcile, and no records are rejected | APPROVED | Commit the transaction, record the successful batch, and publish the data | Automatic | Pipeline Loader |
| Non-critical warning | All critical checks pass but one or more non-critical warnings exist | MANUAL REVIEW | Hold publication and request manual review | Manual | Project Lead or Data Quality Reviewer |
| Critical validation failure | One or more critical checks fail | REJECTED | Roll back the transaction, record the failure, and return a nonzero CLI result | Automatic | Pipeline Loader |
| Record reconciliation failure | Loaded records or aggregate values do not match the approved input | REJECTED | Roll back the entire batch and investigate the discrepancy | Automatic | Pipeline Loader and Project Developer |
| Temporary database failure | Database connection or locking issue prevents completion | FAILED | Retry twice with the documented backoff, then return a nonzero CLI result | Automatic | Pipeline Loader |
| Duplicate successful batch | Batch ID and manifest checksum match a previously successful load | SKIPPED_DUPLICATE | Skip loading and record the duplicate batch attempt | Automatic | Pipeline Loader |
| Incompatible schema | Incoming columns or data types do not match the approved target contract | REJECTED | Stop loading and request correction | Automatic | Project Developer |

### 8.2 Automatic Approval

A batch is automatically approved when the following conditions are satisfied:

- The Transformation Stage handover status is APPROVED.
- All critical pre-load validation checks pass.
- All expected target tables are successfully loaded.
- Target record counts match the approved transformed input counts.
- Record reconciliation is successful.
- No duplicate primary keys or invalid foreign keys exist.
- Required target columns contain no missing values.
- Monetary amounts and quantity totals match the approved transformed datasets.
- No records are rejected during loading.
- No unresolved errors or warnings exist.
- The batch completes within the approved loading window.

After these conditions are satisfied, the transaction is committed and the batch is marked as SUCCESS and APPROVED.

### 8.3 Manual Review

Manual review is required when one or more non-critical warnings are identified, including:

- Unexpected empty datasets.
- Unexpected missing values in optional columns.
- Loading duration exceeding the proposed warning threshold.
- Other non-critical issues that require confirmation before publication.

The project lead or designated data quality reviewer must evaluate the warning and record the following information:

- Reviewer identity
- Review timestamp
- Validation warning
- Review decision
- Justification for approval or rejection

The batch must not be published while the review remains unresolved.

If tentative target changes have already been made, the transaction must be rolled back while review is pending.

An approved warning must be documented, and all critical validation checks must be repeated before publication.

Manual approval must not override critical validation failures.

### 8.4 Rejection and Rollback

A batch must be rejected if any of the following conditions occur:

- The Transformation Stage handover is not approved.
- One or more required transformed files are missing.
- The incoming dataset does not match the approved schema.
- Duplicate primary keys are detected.
- Required foreign key relationships are invalid.
- Required data values are missing.
- Record reconciliation fails.
- Monetary or quantity totals do not match the approved input.
- A critical database error or constraint violation occurs.
- The batch exceeds the maximum approved loading duration.

If a failure occurs, the pipeline must:

1. Roll back the entire database transaction.
2. Preserve the previous successfully loaded dataset.
3. Record the failure in the load logs.
4. Store rejected records and related error information when applicable.
5. Notify the project developer or database administrator.
6. Resolve the identified issue before attempting another load.

### 8.5 Retry Rules

Retries are permitted only for temporary technical failures, such as database connection interruptions or temporary database locks.

| Retry Attempt | Waiting Time | Pipeline Action |
| --- | --- | --- |
| Initial Attempt | None | Execute the scheduled loading process. |
| Retry 1 | 5 minutes | Retry using the same approved transformed datasets. |
| Retry 2 | 10 minutes | Perform the final automatic retry. |
| After Retry Limit | Not applicable | Keep the final attempt FAILED and return a nonzero CLI result. Notification automation is not implemented. |

The maximum number of automatic retries is two after the initial attempt. Retryable failures include connection errors, SQLSTATE class `08`, and PostgreSQL codes `40001`, `40P01`, and `55P03`. The foreground CLI waits 5 or 10 minutes before retrying. Each attempt that reaches audit registration is recorded under its own load-run ID. A retry that reconnects checks `committed_batches`; an earlier attempt that committed despite a lost client connection is therefore recorded as an identical duplicate instead of applying the snapshot again.

The loader does not currently receive a loading-window deadline, so it cannot enforce the approved-window limit. Start it only when the approved window can accommodate the retry delays; automated window-aware deferral remains unimplemented.

Invalid data, missing files, and incompatible schemas must not be automatically retried without correction.

If the connection is interrupted during commit, the committed-batch registry must be checked before retrying to determine whether the previous transaction succeeded.

### 8.6 Completion and Handover

After a batch is successfully committed, the Load Stage must generate a completion report containing the following information:

- Load run ID
- Transformation run ID
- Extraction run ID
- Batch ID and batch window
- Target tables successfully loaded
- Total records received
- Total records loaded
- Total records inserted
- Total records updated
- Total records unchanged
- Total records deleted
- Total records rejected
- Pre-load and post-load validation results
- Load start and completion timestamps
- Total loading duration
- Load code and schema versions
- Final batch status
- Final acceptance decision
- Available reporting datasets

The project team, designated data owner, and downstream reporting users must be notified through the approved notification channel, such as email or an internal pipeline notification.

The previous accepted warehouse snapshot must remain available if the current batch fails or requires manual review.

### 8.7 Validation Summary

| Validation Component | Current Result |
| --- | --- |
| Pre-Load Validation | Synthetic E2E: approved manifest, checksum, header/count, PK/FK, target-column/type, and permission checks exercised |
| dim_product Load | Synthetic PostgreSQL E2E PASS |
| dim_order Load | Synthetic PostgreSQL E2E PASS |
| fact_order_item Load | Synthetic PostgreSQL E2E PASS; orphan-FK rejection PASS |
| fact_inventory_snapshot Load | Synthetic PostgreSQL E2E PASS (zero-row fixture) |
| fact_stock_movement Load | Synthetic PostgreSQL E2E PASS (zero-row fixture) |
| agg_monthly_product_demand Load | Synthetic PostgreSQL E2E PASS (zero-row fixture) |
| agg_monthly_order_sales Load | Synthetic PostgreSQL E2E PASS (zero-row fixture) |
| agg_monthly_product_movement Load | Synthetic PostgreSQL E2E PASS (zero-row fixture) |
| agg_annual_stock_in Load | Synthetic PostgreSQL E2E PASS (zero-row fixture) |
| Record Reconciliation | Synthetic target counts and exact business values PASS |
| Aggregate Reconciliation | Synthetic full ETL readback passed for fractional monthly demand and source-precision monthly sales; broad client-data reconciliation remains unverified |
| Rollback and Idempotency | Synthetic E2E: identical batch skipped, changed checksum rejected, FK failure audited, prior snapshot preserved |
| Overall Load | Local code and synthetic evidence complete for the tested slice; client-data, retention/operations, and formal Stage 3 acceptance remain pending |

The validation summary records the synthetic checks completed so far; it does not represent a client-data run or full Load Stage acceptance.

## 9. Common Load Problems and Mitigation

The SmartStock Pipeline may encounter loading issues related to database connectivity, transformed data completeness, target constraints, batch execution, and storage availability.

The following table presents possible loading problems, their causes, potential impacts, and proposed mitigation strategies.

| Problem | Possible Cause | Impact | Proposed Mitigation |
| --- | --- | --- | --- |
| Duplicate Records After Rerun | The same batch is loaded multiple times without checking its previous execution status. | Duplicate records may result in inflated sales, inventory, and demand totals. | Check the committed-batch registry, enforce unique primary keys, and use transactional full-snapshot reconciliation. |
| Foreign Key Violation | Fact or aggregate records are loaded before their corresponding dimension records, or required dimension records are missing. | Loading may fail or produce invalid analytical relationships. | Validate foreign keys before loading and load dimension tables before dependent fact and aggregate tables. |
| Partial Data Load | Database interruption or application failure occurs before all tables are successfully loaded. | The target database may contain incomplete or inconsistent records. | Perform all target changes within one database transaction and roll back the entire batch when a failure occurs. |
| Schema Mismatch | The transformed dataset contains unexpected columns, missing fields, or incompatible data types. | Loading may fail or result in inaccurate target values. | Validate the input schema and approved data contract before loading. Reject incompatible datasets. |
| Incomplete Snapshot | Incremental-only data is incorrectly treated as a complete cumulative snapshot. | Existing historical records may be unintentionally removed during full refresh. | Require a complete cumulative snapshot declaration and validate the input manifest before replacing target data. |
| Outdated Aggregate Records | Late-arriving orders, corrections, or deleted records are not reflected in the transformed aggregate datasets. | Monthly sales, product demand, and stock movement reports may contain outdated values. | Require corrected aggregate datasets from the Transformation Stage and load only the latest approved batch. |
| Numerical Precision Loss | Quantity or monetary values exceed the supported target data type or precision. | Sales totals, stock quantities, and analytical results may become inaccurate. | Verify numerical compatibility with the approved schema and reject incompatible values instead of rounding or converting them silently. |
| Slow Loading Process | Large data volume, inefficient insertion methods, or competing database operations. | Loading may exceed the scheduled completion window and delay reporting. | Use PostgreSQL bulk COPY, appropriate indexes, off-peak scheduling, and a defined execution timeout. |
| Database Locking | Multiple loading processes or database operations access the same target tables. | Loading may be delayed or interrupted. | Use a PostgreSQL advisory lock and schedule loading during periods of low database activity. |
| Insufficient Storage | Temporary staging tables, transaction logs, backups, or retained files consume available storage. | Loading may fail due to insufficient disk space. | Check available storage before loading and enforce approved retention and cleanup policies. |
| Database Connection Failure | PostgreSQL service is unavailable or network connectivity is interrupted. | The scheduled batch cannot be successfully loaded. | Perform connection validation, apply retry rules, and notify the project team if the problem continues. |
| Missing or Corrupted Input Files | Incomplete handover or corruption of transformed CSV files. | Target records may be incomplete or inaccurate. | Verify the presence of all required files, record counts, and SHA-256 checksums before loading. |
| Load Logging Failure | The log directory or audit schema is unavailable. | Batch execution cannot be properly monitored, audited, or recovered. | Validate logging permissions and availability before loading, and commit successful audit records with the target transaction. |

These mitigation strategies are intended to ensure the reliability, accuracy, completeness, and recoverability of the SmartStock Load Stage.

## Expected Output

The expected output of the Load Stage is a validated, reconciled, and traceable analytical dataset stored in the PostgreSQL warehouse schema of the SmartStock Pipeline.

The loaded dimension, fact, and aggregate tables will provide structured data for inventory monitoring, monthly sales and transaction analysis, product demand analysis, stock movement reporting, and downstream forecasting.

Each successfully completed batch must include load metadata, validation results, record reconciliation, and a final acceptance decision.

The Load Stage must ensure that only approved transformed datasets are written to the target database without performing additional extraction, data cleaning, or business transformations.

The loaded data will be made available for downstream reporting and analytics only after all required validation and acceptance conditions have been satisfied.

## References

- [SmartStock Pipeline Repository](https://github.com/ure23/SmartStock_Pipeline)
- [Stage 1: Data Extraction Documentation](../Extraction/extraction.md)
- [Stage 2: Data Transformation Documentation](../Transformation/Transformation.md)

## Issue #19 documentation review — 2026-12-10

Reviewed the nine target-table specifications against `db/warehouse_schema.sql` and the loader dataset contract, including dependency order, validation and reconciliation, audit metadata, duplicate handling, rollback, and retry documentation. The implementation checkpoint and validation summary above distinguish synthetic verification from production operation and disclose that scheduled execution, retention automation, notifications, row-level rejected-record quarantine, real-data loading, and formal business acceptance are not complete. Those items remain proposed or explicitly pending; this document does not claim they are operational.

Verification on the local checkpoint: `python -m unittest discover -s tests -q` (90 passed), `python -m compileall -q smartstock_pipeline tests scripts`, and the isolated synthetic PostgreSQL loader E2E (nine-table load, duplicate skip, modified duplicate rejection, failed-FK audit, prior snapshot preserved). Documentation links and Markdown fences were checked after this review.