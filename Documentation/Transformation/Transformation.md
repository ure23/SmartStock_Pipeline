# Stage 2: Data Transformation Documentation

**Project:** SmartStock: An Inventory and Delivery Tracking System with AI-Assisted Analytics  
**Pipeline stage:** Stage 2 — Transformation  
**Documentation status:** Stage 2 implementation exists in `smartstock_pipeline.transform`; Stage 1 extraction and Stage 2 transformation are separate commands. Business configuration and real-data acceptance remain pending.
**Related document:** `Extraction/extraction.md` (Stage 1)

## Objective

The objective of this stage is to transform validated Stage 1 handover datasets into cleaned, standardized, and business-ready outputs. The implementation profiles, cleans, joins, aggregates, validates, records metadata, and creates an acceptance-gated Stage 3 package. It does **not** query PostgreSQL or load transformed data into the final target database.

> **Implementation alignment note:** Stage 1 runs daily at 02:00 Asia/Manila through the content-hash incremental runner, after an initial full baseline. Each run compares a repeatable-read PostgreSQL snapshot with database-resident primary-key/content-hash state, exports only new/changed rows, and writes deleted-key tombstones. The Stage 1 handover root is `~/.local/share/smartstock-pipeline/handover/`; each immutable `batch-<YYYYMMDDTHHMMSS+0800>/` directory includes the five table CSVs, `deletions.csv`, `extraction_metadata.json`, and `handover_ready.json`. The ready marker is the handover acceptance gate: Stage 2 must ignore batches without a valid marker. The extraction window is `initial_baseline` or `content_changes_since:<previous_run_id>`; the recorded last-successful run/time is not a source-date cutoff. Every run scans all source rows for changes, so the method detects only changes visible in the selected PostgreSQL snapshot, not changes missing from the external source. Batch outputs are owner-restricted and retained without automatic deletion. Stage 1 does not invoke Stage 2.

## 1. Transformation Input and Processing Specification

### 1.1 Input Source

Stage 2 receives the **validated handover output** of Stage 1, rather than querying the SmartStock source database again. A processable batch contains the five table CSVs, `deletions.csv` tombstones, `extraction_metadata.json`, `acceptance.json`, the matching `handover_ready.json`, and the referenced successful restricted Stage 1 run log. The first batch is a full baseline; subsequent table CSVs contain only new/changed rows, so Stage 2 applies updates by primary key and tombstones to cumulative reference state. Stage 2 requires matching run IDs and `APPROVED` acceptance in the metadata, acceptance record, and ready marker; incomplete or inconsistent packages fail closed.

| Validated Stage 1 dataset | Fields expected from extraction contract | Use in transformation |
| --- | --- | --- |
| `products_materials` | `product_id`, `product_name`, `category`, `unit_price`, `reorder_level`, `status`, `updated_at` | Product descriptions and categories; product lookup |
| `inventory` | `inventory_id`, `product_id`, `quantity_on_hand`, `reorder_level`, `last_updated` | Latest on-hand quantities and stock-level analysis |
| `orders` | `order_id`, `customer_id`, `order_date`, `status`, `total_amount` | Order dates, statuses, and order-level references |
| `order_items` | `order_item_id`, `order_id`, `product_id`, `quantity`, `unit_price` | Item-level quantities and sales amounts |
| `stock_movements` | `movement_id`, `product_id`, `movement_type`, `quantity`, `movement_date`, `reference_id` | Quantified inward/outward stock movements |
| `deletions.csv` | `table_name`, `record_id` | Remove source keys from cumulative Stage 2 reference state |

**Stage 1 handover layout:**

```text
~/.local/share/smartstock-pipeline/
  handover/
    batch-<YYYYMMDDTHHMMSS+0800>/
      products_materials.csv
      inventory.csv
      orders.csv
      order_items.csv
      stock_movements.csv
      deletions.csv
      extraction_metadata.json
      acceptance.json
      handover_ready.json       # only for approved batches
  logs/
```

The Stage 2 `parent_run_id` references the Stage 1 `pipeline_run_id` in `extraction_metadata.json` and must match `handover_ready.json`. Copy the Stage 1 `extraction_window` exactly; do not invent or enlarge it. Current run IDs use the `RUN-<uuid>` format. The extraction window is `initial_baseline` or `content_changes_since:<previous_run_id>` and has no source timestamp boundaries.

Stage 2 starts only for a batch with a `handover_ready.json` whose `pipeline_run_id` matches the metadata manifest, and whose required files are readable. The marker means Stage 1 technical extraction/schema/relationship validation and run logging completed; it is not a business approval or a claim of external-source completeness. Stage 2 retains its own profiling, data-quality review, and acceptance decision.

### 1.2 Batch Processing Method

| Item | Specification |
| --- | --- |
| Tool/technology | Implemented Python batch transformation using the standard library for CSV profiling, cleaning, joins, aggregation, JSON metadata, validation, and restricted output files |
| Frequency | Stage 1 batches run daily; Stage 2 is a manually invoked module and is not automatically triggered |
| Schedule | Stage 1 runs at 02:00 Asia/Manila; Stage 2 may begin only after a ready marker is published |
| Batch window | The `extraction_window` recorded in the accepted Stage 1 metadata, including any initial-baseline indicator |
| Processing unit | One Stage 1 validated batch: five table CSVs, `deletions.csv`, extraction metadata, and the matching readiness marker, plus approved historical reference state required for incremental joins |
| Retry approach | Reprocess the same validated input and same rule version, using a new attempt number linked to the same batch; retain failure logs |
| Idempotency | Replace the **same batch's temporary/output files atomically** (rather than append), and use stable source identifiers for deduplication. The same batch and rule version must not create repeated rows or multiply totals. |

Because an incremental `order_items` file may not contain its parent `orders` row (or a product row), Stage 2 uses the **latest previously approved cumulative reference state** plus applicable incremental updates. This reference state must be established using the initial baseline and previously accepted increments, and retained as an approved pipeline artifact; Stage 2 does not requery PostgreSQL. If required parent rows are unavailable, related records are quarantined or the batch is held for review rather than silently discarded.

**Cumulative-state requirement:** The initial baseline and previously approved incremental records must be combined by source primary key to provide the latest approved state; apply each new/changed row as an upsert and each `deletions.csv` row as a keyed removal. Incremental files alone are **not** sufficient for lifetime/monthly summaries or parent lookups. Persist this state as a controlled Stage 2 working reference or receive it as an approved historical handover, without querying PostgreSQL. Apply each changed source key as an update, not an additional historical sale.

**Late changes:** If an older order or stock-movement record is updated and included in a later incremental batch, recompute the affected output keys and affected monthly aggregates using the approved historical state. For an order-date or order-status change, recompute both the original affected reporting month (when known) and the new reporting month. Do not treat the incremental batch alone as the whole historical dataset.

### 1.3 Transformation Scope

| Dataset | Cleaning/standardization | Business-ready outputs |
| --- | --- | --- |
| `products_materials` | Clean product name/category; validate price, identifier, and date | `dim_product` |
| `inventory` | Validate nonnegative quantity, product reference, and update date | `fact_inventory_snapshot` |
| `orders` | Validate order identifier/date/status/amount; use approved order total for monthly sales reporting | `dim_order`, `agg_monthly_order_sales` |
| `order_items` | Validate quantity and unit price; join to order and product; calculate line amount | `fact_order_item`, `agg_monthly_product_demand` |
| `stock_movements` | Validate direction, quantity, date, and product reference; standardize recognized movement codes | `fact_stock_movement`, `agg_monthly_product_movement`, `agg_annual_stock_in` |

### 1.4 Dependencies and Assumptions

1. Process approved Stage 1 input and metadata first, followed by product and order reference data, then inventory and transactional facts, then aggregations.
2. Required keys must be stable across Stage 1 and Stage 2. No assumed source values are generated for missing source identifiers.
3. Each source table may arrive incrementally; historical reference state used for joins and aggregate recomputation must be available and versioned.
4. The source `orders.status` and `stock_movements.movement_type` permitted values must be confirmed from the SmartStock implementation before finalizing status filters and code mappings.
5. The business uses Philippine pesos (PHP) as the proposed reporting currency; the project must confirm that monetary fields are consistently stored in PHP. Prices/amounts must not be replaced with invented values.
6. An inventory snapshot is the available quantity **as of its recorded update**, not a reconstruction of inventory at every past date.
7. `stock-in` records do not necessarily prove a supplier **purchase**; annual stock-in quantity must not be labeled “annual purchased materials” without a verified purchase/source-type field.

## 2. Data Profiling and Issue Identification

Before cleaning, Stage 2 profiles the incoming batch and cumulative reference state and writes a restricted `profile_report.json`. The report contains per-table row and duplicate-primary-key counts, per-column null/distinct/format counts and percentages, and rule-linked findings with affected and total record counts and percentages. It profiles missing values, invalid formats, domain issues, and unmatched foreign keys without copying source cell values; illustrative samples are generated synthetic values. Duplicate primary keys in an input batch fail closed. Approved Stage 1 handovers have already passed duplicate-key validation.

**Current profiling evidence is synthetic only.** No client-derived Stage 2 package has been profiled, so the following test-fixture results are not estimates of client data and must not be reported as actual data-quality rates:

| Synthetic fixture finding | Affected / total | Evidence |
| --- | ---: | --- |
| Product-name whitespace (`P-01`) and category whitespace (`P-01b`) | 1 / 1 each (100%) | `test_profile_reports_rule_linked_aggregate_counts_without_source_samples` |
| Whitespace in order status (`P-01c`) and movement type (`P-01d`) | 0 / 2 (0%); 0 / 1 (0%) | Same baseline fixture |
| Duplicate product key (`P-04`) | 0 / 1 (0%); Stage 1 rejects duplicate keys before an approved handover | Same baseline fixture; duplicate rejection tested separately |
| Required product name / negative product price (`P-02`, `P-03`) | 1 / 1 each (100%) | `test_profile_reports_missing_formats_domain_issues_and_percentages_for_every_table` |
| Negative product reorder level (`P-03b`) | 1 / 1 (100%) in the deliberately-invalid fixture; baseline 0 / 1 (0%) | `test_profile_reports_missing_formats_domain_issues_and_percentages_for_every_table` |
| Invalid inventory quantity / inventory orphan (`P-05`, `P-06a`) | 1 / 1 each (100%) | Same deliberately-invalid fixture |
| Negative inventory reorder level (`P-05b`) | 1 / 1 (100%) in the deliberately-invalid fixture; baseline 0 / 1 (0%) | `test_profile_reports_missing_formats_domain_issues_and_percentages_for_every_table` |
| Invalid order date, unmapped status, negative total (`P-07`–`P-09`) | 1 / 2 each (50%) | Same deliberately-invalid fixture |
| Nonpositive item quantity, negative item price, missing order/product reference (`P-10`–`P-12b`) | 1 / 2 each (50%) | Same deliberately-invalid fixture |
| Orphan movement product, unmapped movement type, zero movement quantity (`P-06b`, `P-13`, `P-14`) | 1 / 1 each (100%) | Same deliberately-invalid fixture |
| Unsupported control characters by source table (`P-15-*`) | 0 / 1, 0 / 1, 0 / 2, 0 / 2, 0 / 1 (0% each) | Baseline fixture; one finding per source table |

These are measured **synthetic fixtures**, not live pipeline data. The intentionally-invalid fixture measures each listed issue; the baseline fixture measures the zero/clean cases. Client-specific counts remain unknown pending approved mappings and an authorized client-data run. The tests also verify all five input tables are profiled, zero-row batches use a null percentage rather than dividing by zero, and serialized reports do not contain source-cell values.

| Table/column | Issue type | Example to investigate (synthetic illustration) | Synthetic fixture affected count | Planned treatment |
| --- | --- | --- | --- | --- |
| `products_materials.product_name`, `.category`; `orders.status`; `stock_movements.movement_type` | Leading/trailing spaces | `"  Clear Glass  "`, `" glass "`, `" delivered "`, `" IN "` | P-01 1/1 (100%); P-01b 1/1 (100%); P-01c 0/2 (0%); P-01d 0/1 (0%) | C-01; trim and count changes |
| `products_materials.product_name` | Blank required value | `""` | P-02 1/1 (100%) in invalid fixture | C-02; quarantine without fabricating |
| `products_materials.unit_price` | Invalid/negative price | `-150.00` | P-03 1/1 (100%) in invalid fixture | C-03/S-03; quarantine |
| `products_materials.reorder_level` | Invalid/negative optional reorder level | `-1` | P-03b 1/1 (100%) in invalid fixture | C-03/S-02; quarantine; blank remains nullable |
| `products_materials.product_id` | Duplicate key | Same `product_id` in two rows | P-04 0/1 (0%) in baseline; Stage 1 duplicate-key test rejects both copies | C-04; fail closed |
| `inventory.quantity_on_hand` | Missing/negative quantity | `NULL`, `-3` | P-05 1/1 (100%) in invalid fixture | C-05/S-02; quarantine |
| `inventory.reorder_level` | Invalid/negative optional reorder level | `-1` | P-05b 1/1 (100%) in invalid fixture | C-05/S-02; quarantine; blank remains nullable |
| `inventory.product_id` | Orphan reference | Product ID absent from approved product state | P-06a 1/1 (100%) in invalid fixture | C-06; resolve approved reference, otherwise quarantine |
| `orders.order_date` | Unparseable date | `31/31/2026` | P-07 1/2 (50%) in invalid fixture | S-01; quarantine |
| `orders.status` | Missing/unrecognized code | `"unknown-code"` | P-08 1/2 (50%) in invalid fixture | C-07/S-04; quarantine pending source-code review |
| `orders.total_amount` | Missing or negative recorded total | `NULL`, `-100.00` | P-09 1/2 (50%) in invalid fixture | C-12/S-03; reject invalid; exclude missing amount from sales aggregate with reason |
| `order_items.quantity` | Invalid, zero, or negative quantity | `0`, `-2` | P-10 1/2 (50%) in invalid fixture; positive fractional NUMERIC values are valid | C-08/S-02; quarantine invalid/nonpositive values without rounding |
| `order_items.unit_price` | Missing/negative price | `NULL`, `-20` | P-11 1/2 (50%) in invalid fixture | C-09/S-03; quarantine |
| `order_items.order_id`, `product_id` | Missing parent reference | ID absent from approved order/product state | P-12a and P-12b 1/2 (50%) each in invalid fixture | C-06; resolve approved reference, otherwise quarantine |
| `stock_movements.product_id` | Orphan reference | Product ID absent from approved product state | P-06b 1/1 (100%) in invalid fixture | C-06; resolve approved reference, otherwise quarantine |
| `stock_movements.movement_type` | Nonstandard/unrecognized code | `" IN "`, `"???"` | P-01d 0/1 (0%) baseline; P-13 1/1 (100%) invalid fixture | C-01/S-05; trim, map only configured values, otherwise quarantine |
| `stock_movements.quantity` | Zero/negative or ambiguous sign | `0`, `-5` | P-14 1/1 (100%) in invalid fixture | C-10/S-02; quarantine; do not infer direction from sign |
| Text fields in each of the five source tables | Unsupported control characters | `[control character]` | P-15: 0 / source-table row count (0%) in baseline fixture | C-11; remove only configured non-meaningful controls and log |

Client-data affected counts are **not available**; do not substitute these synthetic fixture rates for them. Percent = `100 × affected_count / total_records`; for an empty source table, report `0 / 0 (N/A)`. The implemented `profile_report.json` includes a sorted `empty_tables_needing_review` list so absence is visible to the reviewer. This flag does not create a table-specific required-nonempty rule or change acceptance automatically; that business requirement remains unspecified. Every C/S rule above maps to a profile issue or is explicitly preventive.

## 3. Data Cleaning Rules

All cleaning modifications, metric exclusions, and rejections must be traceable by rule ID, source row key, batch ID, and reason. Duplicate source primary keys are rejected before Stage 2 transformation. If a transformation defect creates duplicate output keys, V-02 fails critically; every row for each duplicated key is excluded from the rejected review CSV, the key and occurrence count are recorded, no winner is selected, cumulative state is not advanced, and no handover-ready marker is written.

| Rule ID / name | Target | Condition | Action | Justification | Profile finding(s) |
| --- | --- | --- | --- | --- | --- |
| **C-01 Trim text** | `products_materials.product_name`, `.category`; `orders.status`; `stock_movements.movement_type` | Leading or trailing whitespace | Trim whitespace; count modified rows | Avoid mismatches in display, grouping, and code matching | P-01, P-01b, P-01c, P-01d |
| **C-02 Required product name** | `products_materials.product_name` | Null or empty after trimming | Quarantine row; do not fabricate a name | Product dimension requires a meaningful label | P-02 |
| **C-03 Nonnegative product price/reorder level** | `products_materials.unit_price`, `.reorder_level` | Missing/invalid/negative price, invalid reorder level, or negative reorder level | Quarantine the product row; no default value is substituted | Avoid invalid price and stock-threshold calculations | P-03, P-03b |
| **C-04 Duplicate-key guard** | Each table's source primary key and each transformed output key | Duplicate key in a Stage 2 input batch or output | Reject duplicate source input before transformation. For an output duplicate, fail V-02 and exclude all copies of that key from the rejected review CSV; preserve the key/occurrence audit, select no winner, and publish no ready marker. | Prevent double counts and arbitrary overwrites without inventing a winner rule | P-04; V-02 output duplicate tests |
| **C-05 Valid inventory quantity/reorder level** | `inventory.quantity_on_hand`, `.reorder_level` | Missing/invalid/negative quantity or invalid/negative optional reorder level | Quarantine the inventory row; a missing reorder level is allowed and yields `UNCLASSIFIED` for a positive stock quantity | Prevent invalid stock snapshots without inventing a threshold | P-05, P-05b |
| **C-06 Orphan relationship** | `inventory.product_id`, `order_items.order_id` / `.product_id`, `stock_movements.product_id` | Linked parent ID absent from approved reference state | Try the approved reference snapshot; otherwise quarantine with missing-parent reason | Avoid invalid fact-to-dimension links | P-06a, P-06b, P-12a, P-12b |
| **C-07 Missing/unrecognized order status** | `orders.status` | Blank or not found in configured allowed values | Quarantine pending source-code review | Do not assign a false business state | P-08 |
| **C-08 Positive order quantity** | `order_items.quantity` | Missing, non-finite, zero, or negative value | Quarantine; preserve every positive finite NUMERIC value without rounding | Preserve source quantity precision and correct demand totals | P-10 |
| **C-09 Valid order-item price** | `order_items.unit_price` | Null, nonnumeric, or negative | Quarantine | Prevent invented line amounts | P-11 |
| **C-10 Positive movement quantity** | `stock_movements.quantity` | Missing/invalid, zero, or negative value | Quarantine; current implementation accepts positive whole-number quantities only, while direction comes from the configured movement-type map | Avoid incorrect movement totals without assuming sign conventions | P-14 |
| **C-11 Invalid control characters** | Text fields | Unsupported control characters | Remove only non-meaningful control characters; keep ordinary printable and international characters; log changes | Maintain readable, safe structured output | P-15-<source_table> |
| **C-12 Valid order total** | `orders.total_amount` | Invalid representation or negative recorded total | Reject invalid/negative values. A missing total is allowed on the order dimension but that order is excluded from the sales-amount aggregate with a `B-06` audit reason; do not replace it with a line sum | Keep recorded order totals distinct from derived line amounts | P-09 |

**Missing-value policy:** Reject/quarantine rows when required identifiers, quantities, prices, valid dates, or required join references are missing; preserve nullable optional fields where the output contract allows them (for example, `stock_movements.reference_id`). Never replace unknown business facts with `0`, the current date, or an assumed status.

**Duplicate-key policy:** Stage 1 validates unique primary keys before publishing an approved handover. Stage 2 applies new/changed records to cumulative state by source primary key and treats unchanged content as replay; any duplicate primary key in an input CSV is rejected before transformation. If an internal transformation defect produces duplicate output keys, V-02 records a critical failure and removes every row for each duplicated key only from the rejected review artifact. The batch remains `REJECTED`, cumulative state does not advance, and no ready marker is written. No winner is selected and no duplicate is collapsed into one row. `records_duplicates_removed` remains zero for valid source input; V-02 carries output-duplicate locator/occurrence details.

## 4. Standardization and Data Type Rules

| Rule ID | Column(s) | Input representation | Standard output | On failure |
| --- | --- | --- | --- | --- |
| **S-01 Date/time** | `orders.order_date`, `stock_movements.movement_date`, `products_materials.updated_at`, `inventory.last_updated` | CSV date/time strings | Valid date (`YYYY-MM-DD`) for `orders.order_date`; timestamp (`YYYY-MM-DD HH:MM:SS`) for PostgreSQL `TIMESTAMP`-based fields; include an offset only when the source actually provides a timezone-aware timestamp | Quarantine row and log parse error |
| **S-02 Quantities** | `order_items.quantity`, `stock_movements.quantity`, `inventory.quantity_on_hand`, reorder levels | Numeric/text representation | Preserve `order_items.quantity` as unconstrained `NUMERIC`; use `INTEGER` for stock movement, inventory counts, and reorder levels as declared by their source contracts | Quarantine invalid conversion; never round source order quantities |
| **S-03 Monetary data** | Product/order-item prices, `orders.total_amount` | Numeric/text representation | Preserve `orders.total_amount` as unconstrained `NUMERIC`; source unit prices remain `DECIMAL(12,2)`; compute `line_amount` with decimal arithmetic and `ROUND_HALF_UP` to two places | Quarantine invalid conversion; do not silently round recorded totals |
| **S-04 Order status** | `orders.status` | Source codes | Trim whitespace, then apply the exact configured source-to-canonical map; no case folding is applied | Quarantine blank or unmapped status |
| **S-05 Stock movement type** | `stock_movements.movement_type` | Source code variants | Trim whitespace, then apply the exact configured movement-type map to `IN` / `OUT`; no case folding is applied | Quarantine unmapped value; mapping meaning must be explicitly approved |
| **S-06 Product category** | `products_materials.category` | Category display text | Trim whitespace and preserve the cleaned source category; no category remapping is implemented | Keep distinct source categories separate |
| **S-07 Identifier formatting** | All source primary/foreign keys | CSV value (may be text or numeric) | INTEGER identifier consistent with Stage 1, without floating-point parsing or loss of precision | Quarantine missing/unparseable required IDs |

**Time zone:** The business operates in the Philippines. A PostgreSQL `TIMESTAMP` value without a time zone must not be assigned a UTC or Manila offset by guesswork. Confirm source timestamp semantics first; then use one documented reporting timezone when deriving month/year, recorded in the transformation metadata.

**Precision:** Use decimal arithmetic, not binary floating-point. Preserve source `orders.total_amount` and `order_items.quantity` at their incoming decimal precision through dimensions, facts, aggregates, and the warehouse. Round only derived `fact_order_item.line_amount` to two decimal places as specified by B-01; do not round the recorded order total or ordered quantity.

**Reference values:** Currency code `PHP` applies only to verified Philippine-peso monetary fields. Unit of measure is not in the listed extracted columns; **do not create or convert physical units** in Stage 2 without verified unit data. No country/region conversion is required by this dataset.

## 5. Business Transformation Rules

Rule-linked cleaning, rejection, and metric-exclusion counts are recorded in the manifest/audits. Derived dataset totals are reconciled by V-08. Differentiate quantities **sold in order items** from **stock-outward movement** quantities; they are not automatically equivalent.

| Rule ID | Input columns | Transformation logic | Output column/dataset | Business reason |
| --- | --- | --- | --- | --- |
| **B-01 Line amount** | `order_items.quantity`, `order_items.unit_price` | `line_amount = quantity * unit_price`, rounded to 2 decimal places | `fact_order_item.line_amount` | Item-level sales value |
| **B-02 Order-to-item join** | `order_items.order_id`, `orders.order_id` | Many-to-one join to approved `dim_order` state; unmatched item quarantined | `fact_order_item.order_id`, `order_date`, `order_status` | Correct date and status per item |
| **B-03 Product lookup** | `order_items.product_id`, `products_materials.product_id` | Many-to-one join to approved `dim_product` | `fact_order_item.product_id` | Group demand by product/category |
| **B-04 Reporting period** | `orders.order_date`, `stock_movements.movement_date` | Extract year/month after validated timezone treatment | `order_month`, `movement_month`, `movement_year` | Monthly/annual summaries |
| **B-05 Monthly product demand** | `fact_order_item.quantity`, `order_month`, `product_id`, order status | Sum item quantity by month/product for **source-verified qualifying sales statuses**; record excluded counts | `agg_monthly_product_demand.quantity_sold` | Supports fast/slow-moving based on quantity sold and forecasting-ready history |
| **B-06 Monthly sales** | `dim_order.reported_total_amount`, `order_date`, verified qualifying order status | Group by month; sum validated `orders.total_amount` **once per eligible order** and count distinct eligible `order_id` values; do not sum line amounts as a replacement for the recorded order total | `agg_monthly_order_sales.sales_amount`, `order_count` | Monthly sales and transaction trends |
| **B-07 Movement direction** | `stock_movements.movement_type`, `quantity` | Assign verified `IN`/`OUT` direction and a positive `quantity` measure only after confirming whether the source stores signed or unsigned movement quantities | `fact_stock_movement.movement_direction` | Separate receipts from outward movements |
| **B-08 Monthly movement summary** | `fact_stock_movement.movement_month`, `product_id`, `movement_direction`, `quantity` | Sum quantities by month/product/direction | `agg_monthly_product_movement.quantity_in`, `.quantity_out` | Monthly inventory-movement monitoring |
| **B-09 Annual stock-in** | `fact_stock_movement.movement_year`, `product_id`, `movement_direction`, `quantity` | Sum **IN** quantities by year/product | `agg_annual_stock_in.quantity_in` | Monitor inward materials; **not verified purchase volume** |
| **B-10 Stock level** | `inventory.quantity_on_hand`, `inventory.reorder_level` | If quantity = 0 → `OUT_OF_STOCK`; otherwise if a valid reorder level is absent → `UNCLASSIFIED`; otherwise if quantity <= configured reorder level → `LOW_STOCK`; else → `IN_STOCK` | `fact_inventory_snapshot.stock_level` | Consistent stock-level monitoring; confirm threshold in app configuration |
| **B-11 Fast/slow classification** | `agg_monthly_product_demand.quantity_sold` | Compare eligible monthly quantity sold per product with the adopted default of **10 units**; `>= 10` is `FAST_MOVING`, `< 10` is `SLOW_MOVING` | `agg_monthly_product_demand.movement_class` | Classify demand velocity, **not current stock quantity**; quantity uses the product's configured unit |

**Sales eligibility rule:** The source extraction contract lists `orders.status` but does not establish the source's definitive completed/paid/cancelled status codes. An order with a missing/invalid `total_amount` must not contribute an assumed zero or line-derived value to monthly sales. Before implementing B-05 and B-06, the developer must document which order statuses count as realized sales. Until confirmed, outputs may be produced as **provisional order-activity summaries** but must not be presented as verified completed sales. Record exclusions by reason and status. No status code is invented in this document.

**Fast/slow threshold decision (2026-12-10):** Use **10 units sold per product per calendar month** as the project default, consistent with the configurable default shown by the SmartStock Capstone analytics UI. The comparison is inclusive: 10 or more eligible units is `FAST_MOVING`; fewer than 10 is `SLOW_MOVING`. The configured unit is product-specific; quantities across unlike units are not combined. A product-month with no eligible sales is absent from the current demand aggregate and is not labeled slow. An intentional policy change requires an explicitly approved configuration update; this threshold is a project decision, not evidence of client data or business acceptance.

**Annual purchased-materials limitation:** The available Stage 1 columns identify `movement_type` and `quantity` but do not by themselves prove which incoming movements were supplier purchases. `agg_annual_stock_in` is a defensible current output. To satisfy the separate SmartStock objective of annual **purchased materials**, the project must confirm that an existing movement code specifically identifies purchases or add an approved purchase transaction/source field through a revised extraction contract. Do not relabel all stock-in as purchases.

**Historical demand forecasting handover:** `agg_monthly_product_demand` is the cleaned monthly history that a future SES-based statistical forecasting module can consume. **SES forecasting itself is not performed in this transformation stage** unless separately specified in the analytics workflow. AI-assisted explanations/recommendations are likewise outside the Stage 2 cleaning contract.

**Joins, filtering, and change handling:** Use many-to-one joins on `order_id` and `product_id`. Confirm uniqueness on the parent side before joining, and fail validation if join cardinality multiplies rows. Preserve raw status evidence in `dim_order`. Excluded non-eligible orders remain traceable and are counted; other fact rows are not silently erased. Update or replace affected aggregates when historical source rows change.

**Dimensional approach:** Use stable **source/business identifiers** as keys in this Stage 2 proposal rather than introducing unneeded surrogate keys. A future warehouse may introduce surrogate keys in the Load Stage if justified. Product/order descriptive state is treated as latest-known (Type 1-style replacement) unless history requirements are formally approved; do not claim historical category changes were preserved without snapshots.

## 6. Transformed Data Contract and Naming Convention

### 6.1 Required Output Schemas

The following nine datasets are implemented Stage 2 CSV outputs. Column order is declared by `OUTPUT_HEADERS`; each `manifest.json` dataset entry records the filename, ordered columns, row count, and SHA-256 digest. Logical types below describe the values written by the transformer; they are not a separate SQL DDL contract.

| Output table | Columns and target types | Keys / constraints |
| --- | --- | --- |
| `dim_product` | `product_id` INTEGER **required**; `product_name` VARCHAR **required**; `category` VARCHAR **optional**; `unit_price` DECIMAL(12,2) **required**; `reorder_level` INTEGER **optional**; `product_status` VARCHAR **optional**; `updated_at` TIMESTAMP **optional** | PK `product_id`; nonnegative price/reorder level |
| `dim_order` | `order_id` INTEGER **required**; `customer_id` INTEGER **optional**; `order_date` DATE **required**; `order_status` VARCHAR **required**; `reported_total_amount` NUMERIC **optional** | PK `order_id`; valid mapped status; preserve source total precision |
| `fact_order_item` | `order_item_id` INTEGER **required**; `order_id` INTEGER **required**; `product_id` INTEGER **required**; `order_date` DATE **required**; `order_status` VARCHAR **required**; `quantity` NUMERIC **required**; `unit_price` DECIMAL(12,2) **required**; `line_amount` DECIMAL(12,2) **required** | PK `order_item_id`; FK `order_id` → `dim_order`; FK `product_id` → `dim_product`; quantity > 0; preserve source quantity precision |
| `fact_inventory_snapshot` | `inventory_id` INTEGER **required**; `product_id` INTEGER **required**; `quantity_on_hand` INTEGER **required**; `reorder_level` INTEGER **optional**; `last_updated` TIMESTAMP **optional**; `stock_level` VARCHAR **optional** | PK `inventory_id` for latest-state output; FK `product_id` → `dim_product` |
| `fact_stock_movement` | `movement_id` INTEGER **required**; `product_id` INTEGER **required**; `movement_date` TIMESTAMP **required**; `movement_month` CHAR(7) **required**; `movement_year` INTEGER **required**; `movement_direction` VARCHAR **required**; `quantity` INTEGER **required**; `reference_id` INTEGER **optional** | PK `movement_id`; FK `product_id` → `dim_product`; normalized quantity > 0; direction in source-approved `{IN, OUT}` |
| `agg_monthly_product_demand` | `order_month` CHAR(7) **required**; `product_id` INTEGER **required**; `quantity_sold` NUMERIC **required**; `movement_class` VARCHAR **optional** | Composite PK (`order_month`, `product_id`); product FK; quantity ≥ 0; preserve summed quantity precision |
| `agg_monthly_order_sales` | `order_month` CHAR(7) **required**; `order_count` INTEGER **required**; `sales_amount` NUMERIC **required** | PK `order_month`; counts/amounts ≥ 0; preserve source total precision |
| `agg_monthly_product_movement` | `movement_month` CHAR(7) **required**; `product_id` INTEGER **required**; `quantity_in` INTEGER **required**; `quantity_out` INTEGER **required** | Composite PK (`movement_month`, `product_id`); quantities ≥ 0 |
| `agg_annual_stock_in` | `movement_year` INTEGER **required**; `product_id` INTEGER **required**; `quantity_in` INTEGER **required** | Composite PK (`movement_year`, `product_id`); quantity ≥ 0 |

`fact_inventory_snapshot` above represents the latest inventory state per `inventory_id`. If historical snapshots are later needed, add a reliable `snapshot_as_of`/batch key and change its composite primary key; never pretend a latest-only record is a full history.

### 6.2 Naming Convention

- All files, table names, and columns use lowercase `snake_case`.
- Use `dim_` for descriptive reference tables, `fact_` for record-level measurements, and `agg_` for grouped summaries; raw source filenames keep their Stage 1 contract names.
- Preserve source identifiers as `<entity>_id` (e.g., `order_id`, `product_id`). Retain original IDs for traceability; do not invent numeric surrogate keys.
- Dates/times use `_date`, `_at`, or specific names such as `last_updated`; monthly period columns use `YYYY-MM`.
- Output filenames follow the dataset name, such as `fact_order_item.csv`, under an identified transformation run folder.

### 6.3 Source-to-Target Mapping

Every output column in Section 6.1 is present in the implementation's ordered CSV contract. `manifest.json` repeats each dataset's exact header list and checksum; the Stage 3 loader validates these fields before loading. The transformer writes CSVs and metadata only; it does not create SQL tables.

The Stage 3 snapshot is cumulative, so V-12 evaluates empty **final output datasets**, not empty incremental source deltas. `profile_report.json`, `manifest.json`, and `acceptance.json` carry `empty_output_datasets_needing_review` and the same `empty_dataset_review` record. If any final output has zero rows, Stage 2 holds the package as `MANUAL REVIEW` and withholds `handover_ready.json` until the reviewer re-runs the transformation to a new output directory with one `--acknowledge-empty-dataset <dataset>` per listed output, plus `--empty-dataset-reviewer` and `--empty-dataset-review-note`. The note and exact dataset list are restricted handover metadata; no table is declared business-required or invalid solely because it is empty. The state watermark advances only after the acknowledged package is approved.

| Output dataset | Target column(s) | Source / calculation | Rule |
| --- | --- | --- | --- |
| `dim_product` | `product_id` | `products_materials.product_id` | S-07 |
| `dim_product` | `product_name` | `products_materials.product_name`, trimmed; reject blank | C-01, C-02 |
| `dim_product` | `category` | `products_materials.category`; trim and preserve cleaned source category without remapping | C-01, S-06 |
| `dim_product` | `unit_price` | `products_materials.unit_price`; nonnegative decimal | C-03, S-03 |
| `dim_product` | `reorder_level` | `products_materials.reorder_level`; optional nonnegative integer | S-02 |
| `dim_product` | `product_status` | `products_materials.status`; preserve as product status, not stock balance | C-01 |
| `dim_product` | `updated_at` | `products_materials.updated_at` | S-01 |
| `dim_order` | `order_id` | `orders.order_id` | S-07 |
| `dim_order` | `customer_id` | `orders.customer_id`; reference only (no customer source table in handover) | S-07 |
| `dim_order` | `order_date` | `orders.order_date` | S-01 |
| `dim_order` | `order_status` | `orders.status` through verified approved status mapping | C-07, S-04 |
| `dim_order` | `reported_total_amount` | `orders.total_amount`; source order total, not computed line sum | C-12, S-03 |
| `fact_order_item` | `order_item_id` | `order_items.order_item_id` | S-07 |
| `fact_order_item` | `order_id` | `order_items.order_id`, validated against `dim_order.order_id` | C-06, B-02 |
| `fact_order_item` | `product_id` | `order_items.product_id`, validated against `dim_product.product_id` | C-06, B-03 |
| `fact_order_item` | `order_date`, `order_status` | Lookup through `order_items.order_id = dim_order.order_id` | B-02 |
| `fact_order_item` | `quantity` | `order_items.quantity`, validated positive finite NUMERIC and preserved without rounding | C-08, S-02 |
| `fact_order_item` | `unit_price` | `order_items.unit_price`, validated decimal | C-09, S-03 |
| `fact_order_item` | `line_amount` | `quantity * unit_price`, decimal with two places | B-01 |
| `fact_inventory_snapshot` | `inventory_id` | `inventory.inventory_id` | S-07 |
| `fact_inventory_snapshot` | `product_id` | `inventory.product_id`, validated against product state | C-06 |
| `fact_inventory_snapshot` | `quantity_on_hand` | `inventory.quantity_on_hand` | C-05, S-02 |
| `fact_inventory_snapshot` | `reorder_level` | `inventory.reorder_level` (no undocumented fallback from product) | S-02 |
| `fact_inventory_snapshot` | `last_updated` | `inventory.last_updated` | S-01 |
| `fact_inventory_snapshot` | `stock_level` | Classify quantity against `inventory.reorder_level`; `UNCLASSIFIED` if required threshold missing | B-10 |
| `fact_stock_movement` | `movement_id` | `stock_movements.movement_id` | S-07 |
| `fact_stock_movement` | `product_id` | `stock_movements.product_id`, validated against product state | C-06 |
| `fact_stock_movement` | `movement_date` | `stock_movements.movement_date` | S-01 |
| `fact_stock_movement` | `movement_month`, `movement_year` | Month/year of `movement_date` using confirmed reporting timezone | B-04 |
| `fact_stock_movement` | `movement_direction` | Verified mapping of `stock_movements.movement_type` | S-05, B-07 |
| `fact_stock_movement` | `quantity` | Normalized **positive magnitude** of source movement quantity after sign convention confirmation | C-10, S-02, B-07 |
| `fact_stock_movement` | `reference_id` | `stock_movements.reference_id` (optional, reference meaning to be verified) | S-07 |
| `agg_monthly_product_demand` | `order_month` | Month of qualified `dim_order.order_date` | B-04, B-05 |
| `agg_monthly_product_demand` | `product_id` | `fact_order_item.product_id` | B-05 |
| `agg_monthly_product_demand` | `quantity_sold` | Sum `fact_order_item.quantity` for eligible orders per month/product | B-05 |
| `agg_monthly_product_demand` | `movement_class` | Monthly quantity sold classified using the 10-unit-per-product-month default; policy value is also recorded in `manifest.json` | B-11 |
| `agg_monthly_order_sales` | `order_month` | Month of eligible `dim_order.order_date` | B-04, B-06 |
| `agg_monthly_order_sales` | `order_count` | Count distinct eligible `dim_order.order_id` for the month | B-06 |
| `agg_monthly_order_sales` | `sales_amount` | Sum eligible `dim_order.reported_total_amount` **once per order** | B-06 |
| `agg_monthly_product_movement` | `movement_month` | Month of normalized stock movements | B-04, B-08 |
| `agg_monthly_product_movement` | `product_id` | `fact_stock_movement.product_id` | B-08 |
| `agg_monthly_product_movement` | `quantity_in` | Sum movement quantity where verified direction is `IN` | B-08 |
| `agg_monthly_product_movement` | `quantity_out` | Sum movement quantity where verified direction is `OUT` | B-08 |
| `agg_annual_stock_in` | `movement_year` | Year of verified inward stock movement | B-04, B-09 |
| `agg_annual_stock_in` | `product_id` | `fact_stock_movement.product_id` | B-09 |
| `agg_annual_stock_in` | `quantity_in` | Sum `IN` quantity by year and product; **not necessarily purchases** | B-09 |

**Derived data caution:** The extraction contract has no verified purchase-cost, purchase-order, or stock-holding-cost fields. Stage 2 therefore cannot calculate actual procurement spending or ordering-policy financial effects from these five tables alone. Any additional spending/policy measure requires a formally updated source contract and separately defined transformation rule.

### 6.4 Schema Consistency

Validate the input filenames, required columns, key relationships, and convertible data types against the linked Stage 1 schema/manifest **before** transforming. Missing/renamed required columns are **critical failures**: stop the batch, log the schema difference, and request a versioned contract update. Unexpected additional columns may be logged as warnings and ignored only if they do not affect documented rules. Do not automatically change the output schema or silently reinterpret a source field.

## 7. Transformation Validation and Data Quality Checks

| Check name | Target | Purpose | Measurable pass criterion | Severity |
| --- | --- | --- | --- | --- |
| **V-01 Input reconciliation** | Each incremental input table plus deletion-tombstone counts | Detect unclassified/dropped incoming records | For each CSV table: `input_rows = accepted_insert_or_update_rows + accepted_unchanged_replay_rows + rejected_rows`; unmatched/unclassified input rows = 0. Deletion tombstones are counted separately and applied by source key. | Critical |
| **V-02 PK uniqueness** | Each `dim_`/`fact_` and composite `agg_` key | Prevent double counting | Duplicate output PK count = 0 | Critical |
| **V-03 Required null check** | Required columns in Section 6 | Prevent incomplete records | Missing required output values = 0 | Critical |
| **V-04 Referential integrity** | All declared fact FKs | Prevent orphans | Unmatched output FKs = 0 | Critical |
| **V-05 Format/type conformance** | Dates, IDs, quantities, monetary fields, statuses | Ensure contract adherence | Invalid converted outputs = 0 | Critical |
| **V-06 Business arithmetic** | `fact_order_item.line_amount` | Verify line calculations | Every amount equals rounded `quantity × unit_price`; no negative values | Critical |
| **V-07 Join cardinality** | Order/product lookups | Prevent row multiplication | Each accepted order item yields exactly one joined fact row | Critical |
| **V-08 Aggregation reconciliation** | Monthly demand/sales and stock summaries | Detect inflated/missing measures | Demand and movement aggregates equal eligible contributing fact quantities; monthly sales sums equal eligible **order-level `orders.total_amount` values counted once per `order_id`** | Critical |
| **V-09 Exclusion audit** | Status filtering, duplicate/quarantined rows | Ensure exclusions are explained | Excluded counts and rule/reason codes fully logged | Critical |
| **V-10 Rejection threshold** | All processed row-level inputs | Control overall quality | `rejected_rows / input_rows <= 1%` (adopted project default; see Section 10) | Warning/Review above threshold; any unresolved critical integrity failure stops |
| **V-11 Order-vs-line comparison** | `orders.total_amount` vs associated line sum | Identify possible differences | Record discrepancy count and totals; investigate because discounts, adjustments, fees, and payment behavior are **not fully represented** in this extraction contract | Non-critical warning unless project verifies equality is required |
| **V-12 Empty output review** | All nine cumulative Stage 3 output datasets | Prevent an unexplained zero-row dataset from being silently accepted | List every zero-row output dataset; without exact dataset acknowledgments, reviewer identity, and a non-empty note, hold as `MANUAL REVIEW` and publish no ready marker/state update. With matching evidence, record the reviewer and list in the manifest and acceptance record. | Review |

**Reconciliation details:** For latest-state merging, account for incoming unique inserts, updates that replace existing keyed records, unchanged replays, duplicates, and quarantined input rows separately; do not label a valid update as a second sale. Do not use `input_rows = output_aggregate_rows + rejected_rows` for grouped outputs. Instead reconcile eligible contributing source/fact rows and quantity/amount totals, because many items intentionally produce one aggregate row. For joins, validate the parent key uniqueness and join row cardinality. Filtered-out records are counted by status and reason; cleaning modifications are counted separately as `records_modified`, not rejected.

**Verification evidence:** synthetic profile/package tests cover value-free counts, percentages, all five tables, rule IDs, and no-source-value serialization. The current local unit suite passed **138 tests**; `compileall` and `git diff --check` passed. Fast/slow classification is covered at the 9/10-unit boundary; V-10 covers the 1%/2% rejection-rate boundary, including blank required product names above the existing threshold. V-02 verifies duplicate keys, excludes every duplicate-key copy from rejected review CSVs, and preserves the critical failure/no-ready-marker gate. Source empties remain visible in `empty_tables_needing_review`; zero-row final outputs require explicit V-12 review but are not declared invalid by an invented table-specific business rule. Current-branch PostgreSQL E2E passed for Stage 1→2→3 readback and for Stage 3 matched-update/new-insert/stale-delete reconciliation using synthetic fixtures and disposable databases. No client-derived package was transformed, so actual batch counts, client profiling, and business acceptance remain unverified.

## 8. Transformation Metadata and Log Specification

Each attempt creates one transformation-level manifest and a restricted per-run log directory. The excerpt below is synthetic and reflects the current implementation's field names and value formats; it is not a client-data run.

| Field | Purpose | Actual field / format |
| --- | --- | --- |
| `run_id` / `attempt_id` | Unique transformation attempt | `TRF-<uuid>`; `attempt_id` equals `run_id` |
| `parent_run_id` | Stage 1 extraction run | `pipeline_run_id` from the validated Stage 1 package |
| `batch_id` | Logical Stage 1 batch | The parent `pipeline_run_id` |
| `extraction_window` | Input window | Copied exactly from Stage 1 metadata |
| `source_snapshot_created_at` | Stage 1 source snapshot ordering watermark | Timezone-aware Stage 1 `created_at`, normalized to UTC; Stage 3 uses it to reject stale cumulative snapshots |
| `started_at`, `ended_at`, `duration_seconds` | Runtime timing | UTC ISO-8601 timestamps and elapsed seconds |
| `status` | Stage 3 loader status | `SUCCESS` only for an approved package; otherwise the `MANUAL REVIEW` or `REJECTED` state |
| `stage2_acceptance_status` | Stage 2 decision | `APPROVED`, `MANUAL REVIEW`, or `REJECTED`; failures before package completion are `FAILED` in the run-log manifest |
| `records_read` | Raw input rows read | Per input table |
| `records_accepted_insert_or_update` | Accepted changed input rows | Per table; unique accepted inserts/updates in this batch |
| `records_accepted_unchanged_replay` | Accepted identical replay rows | Per table |
| `records_rejected` | Quarantined invalid input rows | Per table; also linked to rule and reason |
| `records_duplicates_removed` | Removed duplicate input copies | Per table; currently zero for approved Stage 1 inputs because duplicate keys are rejected at the Stage 1 gate |
| `records_modified` | Unique input rows changed by cleaning | Per table, scoped to this batch |
| `records_excluded` | Valid rows omitted from a particular metric | Counts by exclusion reason/status |
| `rules_applied` | Cleaning-rule activity | Count map by rule ID, scoped to changed batch inputs |
| `validation_results` | Output and batch checks | Check ID, result, severity, affected count, and applicable details |
| `error_code`, `error_message` | Failure context | Stable validation code/reasons or sanitized exception summary |
| `transformation_version`, `configuration_sha256` | Reproduction context | Rule version and hash of the approved configuration file |
| `datasets`, `output_manifest` | Output information | Filenames, ordered columns, row counts, and SHA-256 digests |
| `empty_output_datasets_needing_review`, `empty_dataset_review` | Explicit zero-row output review | Exact empty output list, reviewer status, acknowledged dataset names, reviewer identity, and short note; required for Stage 3 handover when any output count is zero |
| `log_directory`, `event_log` | Operational-log references | Per-run directory and `events.jsonl` path |

**Synthetic manifest excerpt (field names follow the implementation; checksum/timestamps are placeholders):**

```json
{
  "run_id": "TRF-<synthetic-uuid>",
  "parent_run_id": "RUN-SYNTHETIC-1",
  "batch_id": "RUN-SYNTHETIC-1",
  "extraction_window": "full_snapshot",
  "source_snapshot_created_at": "2026-01-01T00:00:00Z",
  "status": "SUCCESS",
  "stage2_acceptance_status": "APPROVED",
  "records_read": {"products_materials": 1, "inventory": 0, "orders": 1, "order_items": 1, "stock_movements": 0},
  "records_accepted_insert_or_update": {"products_materials": 1, "inventory": 0, "orders": 1, "order_items": 1, "stock_movements": 0},
  "records_rejected": {"products_materials": 0, "inventory": 0, "orders": 0, "order_items": 0, "stock_movements": 0},
  "records_modified": {"products_materials": 1, "inventory": 0, "orders": 1, "order_items": 0, "stock_movements": 0},
  "rules_applied": {"C-01": 2},
  "validation_results": [{"check_id": "V-01:products_materials", "result": "PASS", "severity": "CRITICAL", "affected_count": 0}],
  "output_manifest": {"dim_product.csv": {"rows": 1, "sha256": "<synthetic checksum>"}}
}
```

A corresponding synthetic event log has one JSON object per line, for example `run_started`, `validation_completed`, and `output_published`; failed package preflight uses `run_failed` and records the sanitized failure reason in the run-log manifest/report. These examples describe the tested synthetic fixture only; they are not an actual client transformation run.

The run-log directory also contains `validation_report.json` and `output_info.json`. `events.jsonl` is append-only and records `run_started`, `validation_completed`, `output_published`, and `run_failed` events as applicable. Failed attempts retain a manifest, validation failure reason, and `output_info.json` with `available: false` when those files can be written; no output-ready marker is published and approved state is not advanced. Sample fixture IDs, values, and any example counts in this section are synthetic format illustrations, not client-data evidence.

**Implemented output:** each transformation attempt writes a restricted output directory containing `manifest.json`, `profile_report.json`, `validation_report.json`, `quarantine.csv`, `exclusion_audit.json`, nine dataset CSVs, and their checksums. The manifest records run/batch lineage, per-batch input/accept/reject/modified counts, rule statistics scoped to the incoming batch, configuration hash, validation results, duration, and a pointer to the run log. Critical validation failures include a stable error code and the failed check IDs; pre-publication exceptions are stored in the failure manifest. The required owner-only `--log-dir` contains one owner-only `<run_id>/` directory per attempt with a machine-readable `manifest.json`, append-only `events.jsonl`, `validation_report.json`, and `output_info.json`. Started, validation-completed, output-published, and failed-attempt events are recorded, including when no output package is published. The transformer is manually invoked and does not copy Stage 1 logs. Automated retention cleanup is not implemented, and deployment must choose the approved log root/retention procedure.

## 9. Log Retention, Rejected Data, and Access

The run-log directory and files are owner-only (0700/0600). Retention duration, a permanent deployment path, and archive/deletion roles remain **proposals, not implemented policy**. Automated transformation-log retention and cleanup are not implemented; no 30-day Stage 2 retention is currently guaranteed.

| Item | Proposed policy |
| --- | --- |
| Transformation operational logs | Retain for **at least 30 days** after each run, consistent with the previously proposed minimum Stage 1 log retention; retain longer if an issue remains open |
| Log location | Project-controlled, access-restricted `pipeline/logs/transformation/` (or equivalent approved storage) |
| Quarantine location | `pipeline/quarantine/transformation/<run_id>/` containing rejected row keys/minimum necessary values, rule ID, reason, and batch lineage |
| Quarantine retention | At least 30 days and longer while an incident, audit, correction, or rerun is unresolved |
| Read permissions | Authorized project developers / designated data-quality reviewer only |
| Write permissions | Transformation service account for batch results; authorized developers for controlled remediation |
| Delete permissions | Designated project administrator/owner following documented retention and approval checks |
| Archiving | Archive records still needed for audit or ongoing issue analysis before scheduled deletion |
| Deletion process | Scheduled cleanup by designated administrator only **after** retention period and confirmation of no active investigations or dependencies |
| Security | No passwords, database credentials, or unnecessary customer-identifying details in logs; restrict access and protect storage |

Stage 1 owns extraction logs (source retrieval, extraction completeness, and source-to-staging checks). Stage 2 owns transformation logs (profiling, cleaning, conversion, aggregations, rejected data, and output validation). Keep log ownership and retention distinct even if both use shared infrastructure. Any separately retained audit records require an approved retention policy; no longer audit retention period is claimed here.

**Quarantine table (implemented as `quarantine.csv`):** The restricted per-run CSV is the Stage 2 tabular quarantine artifact; it contains `run_id`, `parent_run_id`, `batch_id`, `rejected_at`, `table_name`, `source_record_id`, `rule_id`, and `rejection_reason`. It is stored with the transformation output and checksummed in the manifest; this implementation does not insert rejected rows into a separate PostgreSQL quarantine table. The per-run logs and manifest also record rejected counts. Keep the artifact limited to row keys and reasons rather than copying full source records.

## 10. Transformation Acceptance and Handover Rules

**Rejection-threshold decision (2026-12-10):** Following the project owner's instruction to resolve the open policy, adopt **1%** of row-level input records in a logical batch as the default limit. Count only rows actually rejected/quarantined; do not count rows that were cleaned and retained. At or below 1%, the batch may be automatically approved only if all critical checks pass and no other review warning exists. Above 1%, hold the batch for manual review. The engineering rationale is to make automatic approval a small, measurable exception allowance while ensuring any critical integrity failure blocks regardless of percentage; it is not a client-approved tolerance or observed quality rate. The explicitly configured threshold remains overridable only through an approved policy update, and each run records its effective value. This is a project default, not evidence of client/business acceptance.

| Condition | Acceptance criteria | Pipeline action | Decision / responsible role |
| --- | --- | --- | --- |
| **Automatic approval** | Stage 1 handover approved; every critical V-check passes; rejected share ≤ 1%; no non-critical warning requiring review; required outputs and checksums complete | Mark `APPROVED`; provide Load handover | Automatic batch rule |
| **Manual review** | Critical checks pass, but a non-critical warning exists **or** rejection share > 1% | Hold handover; determine whether a documented, project-authorized exception can be approved or whether correction/rerun is required | Manual: assigned project data-quality reviewer / project lead |
| **Rejection or failure** | Any critical validation fails, schema is incompatible, unresolved required references remain, or outputs cannot be reliably reproduced | Mark `REJECTED`/`FAILED`; quarantine invalid rows, fix issue, retry same batch without append duplicates | Automatic stop; developer resolves, reviewer approves rerun |
| **Handover to Load** | Batch approved; all output files, row counts, schemas, validation results, checksum metadata and lineage are present | Publish immutable accepted batch folder for Stage 3 | Automatic publication after approved decision |

### 10.1 Handover Package

Provide to Stage 3: approved `dim_`, `fact_`, and `agg_` CSV files from Section 6; output schema/version; `run_id`, `parent_run_id`, batch window; acceptance decision; count and reconciliation summaries; checksums; and pointers to restricted quarantine and validation logs. **Do not load records into the warehouse in Stage 2.**

### 10.2 Validation Summary Template

| Component | Validation result |
| --- | --- |
| Product and order dimensions | Synthetic tests; live approved package not run |
| Inventory snapshot facts | Synthetic tests; source inventory data availability and live package not verified |
| Order-item facts and monthly demand/sales | Synthetic tests; production business status mapping and live package not approved |
| Stock-movement facts and movement/stock-in aggregates | Synthetic tests; approved movement mapping and populated source data not verified |
| Overall transformation acceptance | Per-package gate implemented; no production/business acceptance claimed |

Update this summary only with actual run evidence. Synthetic test results do not establish client-data or business acceptance.

## 11. Common Transformation Problems and Mitigation

| Problem | Possible cause | Impact | Proposed mitigation |
| --- | --- | --- | --- |
| Duplicate rows after batch rerun | Appending an output for the same batch more than once | Repeated item facts and inflated totals | Stable batch IDs; replace/commit batch output atomically; unique source keys; rerun idempotency test |
| Incremental item lacks parent order/product | Parent record unchanged, so absent from current incremental file | Unmatched joins and missing product/month attribution | Join to previously approved reference snapshot; quarantine if still missing; never silently discard |
| Conflicting duplicate records with no timestamp | Source updates yield repeated key without reliable ordering | Incorrect version selected | Quarantine conflicting versions and request review; do not arbitrarily choose last CSV row |
| Incorrect sales totals | Treating pending/cancelled/nonqualifying orders as completed sales | Inflated business performance figures | Verify official source statuses, document eligibility rules, and log excluded records |
| Fast/slow classification based on stock on hand | Using current inventory balance rather than quantity sold | Misleading movement category | Calculate monthly `quantity_sold` from eligible order items; approve classification threshold |
| “Purchases” overstated | Counting all stock-in records as supplier purchases | Incorrect annual procurement report | Report stock-in separately; require verified purchase codes/records before producing a purchased-materials metric |
| Invalid date or timezone assumption | Mixed date strings or timezone-naive timestamps | Incorrect monthly or annual grouping | Enforce S-01; confirm reporting timezone; quarantine unparseable dates |
| Arithmetic/rounding inconsistencies | Floating-point calculation or rounding at inconsistent steps | Line and monthly amount mismatches | Use decimal arithmetic, consistent 2-decimal rounding, and V-06/V-08 checks |
| Aggregated history misses late changes | Historical order/item is updated outside the current reporting month | Stale month totals and forecasts | Recompute affected monthly aggregate keys using approved historical reference state |
| Row multiplication after join | Parent lookup has nonunique `order_id` or `product_id` | Inflated quantities and sales | Deduplicate/validate reference keys before joining; critical join-cardinality check |
| Unexpected extraction schema change | Field renamed/missing or type changed | Transformation script fails or misreads data | Preflight contract/schema version check; log and stop until approved mapping update |
| Large batch delays handover | Data volume increases or expensive aggregation | Stage 3 receives data late | Process by batch/window, cache approved reference state, profile expensive joins, and optimize group operations |
| Unsupported stock movement direction | Source contains an unapproved movement type | Wrong inward/outward totals | Maintain source-approved code mapping; quarantine unknown codes and review with developer |
| Quarantine/log accumulation | No retention cleanup | Storage growth or unwanted sensitive-data exposure | Enforce Section 9 access, retention, archival, and deletion policies |

## Expected Output and Implementation Checklist

The transformation implementation and its synthetic tests are in place. Current evidence is limited to synthetic fixtures; client-specific source mappings, actual client profiling, an authorized client-data run, and production/business acceptance remain open requirements.

- [x] Verify and document the Stage 1 input filenames, handover marker/acceptance files, run-ID lineage, and extraction-window contract.
- [ ] Confirm the business-approved order-status/movement mappings and source/reporting timezone for client data.
- [x] Implement the profiler and document synthetic fixture counts/percentages; run it on a client batch only after authorization and approved configuration.
- [x] Implement and synthetically test cleaning, standardization, joins, derived columns, and aggregates.
- [ ] Confirm client-source sales eligibility/status mappings.
- [x] Adopt the 10-unit-per-product-month fast/slow classification default; synthetic boundary test covers 9 vs. 10 units.
- [x] Adopt the 1% rejected-row-share project default; synthetic V-10 boundary test covers 1% vs. 2%.
- [ ] Verify whether source movements distinguish purchases from other stock-in movements.
- [x] Exercise V-01–V-12 on synthetic packages; validate and retain evidence for an authorized actual batch separately.
- [x] Generate a synthetic output package for Stage 3 contract verification; an approved client-data handover remains unverified.
