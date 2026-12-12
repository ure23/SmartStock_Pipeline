# Unit test suites

The unit tests are grouped below by ETL stage. They remain in the top-level `tests/` directory so the project's single discovery command stays simple. Unit tests use temporary files, mocked database/catalog cursors, or patched connection functions; they do not require a live PostgreSQL server. The PostgreSQL E2E scripts live separately under `scripts/` and create/drop a disposable database only when explicitly authorized and given storage-check settings.

Install the declared dependency and run the complete unit suite:

```sh
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
```

## 1. Extraction

Files: `test_extract_inventory.py`, `test_extract_orders.py`, `test_extract_products_materials.py`, `test_extract_stock_movements.py`, `test_validate_contract.py`, `test_run_pipeline.py`, `test_incremental_pipeline.py`, `test_acceptance.py`, `test_run_metadata.py`, `test_scheduled_runner.py`, `test_db.py`, `test_workbook_order_mapping.py`, and `test_workbook_product_mapping.py`.

| Case | Input / expected behavior | Test evidence |
| --- | --- | --- |
| E1 — successful retrieval | Valid mocked source rows export to contract-shaped CSVs with identifiers and counts preserved. | `test_extract_orders.py::test_exports_both_tables_and_preserves_order_id`; corresponding exporter tests for the other tables. |
| E2 — completeness | Empty primary keys, missing files/columns, or invalid field shape fail validation without exposing source values. | `test_validate_contract.py::test_type_and_primary_key_errors_do_not_disclose_values`, `test_missing_csv_path_is_rejected`, and exporter missing-column tests. A generic percentage threshold for blank non-key fields is not defined by the current source contract, so none was invented. |
| E3 — date text in an ID | Date-shaped strings in integer product/order IDs are rejected without echoing the value. | `test_validate_contract.py::test_date_text_in_an_integer_primary_key_is_rejected_without_echoing_it`. |
| E4 — successful extraction handover | A valid mocked run is published atomically with restricted modes and an approval marker. | `test_run_pipeline.py::test_validated_batch_is_published_atomically_with_restricted_modes`. |
| E5 — empty source | Empty source tables produce valid header-only CSVs. | `test_extract_inventory.py::test_empty_source_writes_header_only_csv` and `test_extract_orders.py::test_empty_sources_write_both_headers`. |

## 2. Transformation

File: `test_transform.py`.

| Case | Input / expected behavior | Test evidence |
| --- | --- | --- |
| T1 — successful transformation | Valid source state produces reconciled output and expected aggregates. | `test_transform_outputs_and_reconciles_business_metrics` and `test_full_snapshot_package_publishes_approved_outputs_and_state`. |
| T2 — missing required value | Blank product names are quarantined; no placeholder is substituted. | `test_blank_required_product_name_is_quarantined_not_fabricated`. |
| T3 — conversion | Fractional quantities, decimal precision, and date/timezone handling are preserved/validated. | `test_fractional_order_quantities_and_order_amount_precision_are_preserved` and date/timezone validation tests. |
| T4 — standardization | Whitespace is cleaned and approved order-status mappings are applied. | `test_transform_outputs_and_reconciles_business_metrics`. |
| T5 — invalid/unconvertible values | Invalid domain values and unmapped types are quarantined or fail the relevant validation. | `test_invalid_rows_are_quarantined_and_unmapped_types_not_guessed`. |
| T6 — duplicate detection | Duplicate business keys fail the validation gate. | `test_validation_suite_covers_integrity_types_aggregates_exclusions_and_order_lines` adds a duplicate fact key and asserts `V-02:fact_order_item` fails. |

## 3. Loading

Files: `test_load_pipeline.py` and `test_load_retry.py`.

| Case | Input / expected behavior | Test evidence |
| --- | --- | --- |
| L1 — target schema match | Mocked catalog rows matching all nine target tables/columns/types pass the contract check. | `test_load_pipeline.py::test_target_schema_match_is_checked_with_mocked_catalog_rows`. |
| L2 — existing records | Existing/new/changed/deleted keys are classified separately. | `test_existing_warehouse_rows_are_classified_as_insert_update_delete`. **Boundary:** Stage 3 accepts full-cumulative snapshots and transactionally replaces the snapshot; it does not implement an incremental “existing rows are not sent to INSERT” path. |
| L3 — new records | New-key counts are classified as insertion candidates. | `test_existing_warehouse_rows_are_classified_as_insert_update_delete` and the parameterized insert test. As above, actual target replacement loads the complete approved snapshot. |
| L4 — database connection failure | Connection failure returns an error and no warehouse insert occurs; transient errors follow the bounded retry schedule. | `test_database_connection_failure_occurs_before_any_warehouse_insert` and `test_load_retry.py` retry tests. |
| L5 — invalid constraints | Duplicate keys, null required values, and orphan foreign keys are rejected with locators/reason codes, not cell values. | `test_duplicate_primary_key_is_rejected_with_a_locator_only`, `test_missing_required_stage_value_is_rejected_with_a_locator_only`, and `test_orphan_foreign_key_is_rejected_without_exposing_row_values`. |
| L6 — valid staged rows | Valid mocked staging checks produce no rejections, a successful insert count, and passing post-load validations. | `test_valid_staging_rows_pass_all_preinsert_integrity_checks` and `test_postload_validation_passes_all_six_critical_checks`. |
| L7 — insertion failure | An insert exception escapes the transaction context and triggers rollback. | `test_insertion_failure_triggers_transaction_rollback`. |
| L8 — successful insert | A parameterized staged INSERT reports the actual cursor row count. | `test_warehouse_insert_uses_parameterized_batch_and_reports_inserted_rows`. |

## CI boundary

`.github/workflows/tests.yml` runs compile checks and the database-independent unit suite on push, pull request, or manual dispatch. It does not create a PostgreSQL database, load client data, or prove production/business acceptance. Those are separate, explicitly gated E2E and operational checks.
