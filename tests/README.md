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
| E2 — completeness | Required missing values are detected; exceeding the existing 1% rejected-row gate produces a failed V-10 validation check and a review hold. | `test_transform.py::test_missing_required_values_above_existing_rejection_threshold_hold_for_review` asserts the 2/100 blank required names, V-10 `FAIL`/`REVIEW`, exact rate/threshold, `MANUAL REVIEW`, and no ready marker; `test_rejection_threshold_uses_inclusive_one_percent_boundary` covers the inclusive boundary. |
| E3 — date text in an ID | Date-shaped strings in integer product/order IDs are rejected without echoing the value. | `test_validate_contract.py::test_date_text_in_an_integer_primary_key_is_rejected_without_echoing_it`. |
| E4 — successful extraction handover | A valid mocked run is published atomically with restricted modes and an approval marker. | `test_run_pipeline.py::test_validated_batch_is_published_atomically_with_restricted_modes`. |
| E5 — empty source | Empty optional tables remain valid; an empty table explicitly required by the source contract fails Stage 1 validation; zero-row final outputs hold Stage 2 for explicit review. | `test_run_pipeline.py::test_empty_source_fails_only_when_rows_are_required_by_the_configured_contract`, header-only exporter tests, and `test_full_snapshot_package_publishes_approved_outputs_and_state` (exact Stage 2 reviewer acknowledgment). |

## 2. Transformation

File: `test_transform.py`.

| Case | Input / expected behavior | Test evidence |
| --- | --- | --- |
| T1 — successful transformation | Valid source state produces reconciled output and expected aggregates. | `test_transform_outputs_and_reconciles_business_metrics` and `test_full_snapshot_package_publishes_approved_outputs_and_state`. |
| T2 — missing required value | Blank product names are quarantined; no placeholder is substituted. | `test_blank_required_product_name_is_quarantined_not_fabricated`. |
| T3 — conversion | Fractional quantities, decimal precision, and date/timezone handling are preserved/validated. | `test_fractional_order_quantities_and_order_amount_precision_are_preserved` and date/timezone validation tests. |
| T4 — standardization | Whitespace is cleaned and approved order-status mappings are applied. | `test_transform_outputs_and_reconciles_business_metrics`. |
| T5 — invalid/unconvertible values | Invalid domain values and unmapped types are quarantined or fail the relevant validation. | `test_invalid_rows_are_quarantined_and_unmapped_types_not_guessed`. |
| T6 — duplicate detection | All copies of a duplicate key are excluded from the rejected review dataset; V-02 still fails, no winner is chosen, and no ready marker is written. | `test_duplicate_key_partition_excludes_every_copy_without_selecting_a_winner` and `test_rejected_review_output_excludes_all_duplicate_key_copies`; `test_validation_suite_covers_integrity_types_aggregates_exclusions_and_order_lines` also asserts the critical V-02 failure. |

## 3. Loading

Files: `test_load_pipeline.py` and `test_load_retry.py`.

| Case | Input / expected behavior | Test evidence |
| --- | --- | --- |
| L1 — target schema match | Mocked catalog rows matching all nine target tables/columns/types pass the contract check. | `test_load_pipeline.py::test_target_schema_match_is_checked_with_mocked_catalog_rows`. |
| L2 — existing records | Existing keys are identified and updated in place; they are excluded from INSERT while absent target keys are removed. | `test_existing_rows_are_updated_and_new_rows_alone_are_inserted`, `test_full_snapshot_delete_removes_only_keys_absent_from_stage`, and the PostgreSQL E2E (existing product updated; stale product and dependent fact deleted). |
| L3 — new records | Only keys absent from the target are selected for insertion. | `test_existing_rows_are_updated_and_new_rows_alone_are_inserted` asserts the `NOT EXISTS` anti-join; the PostgreSQL E2E verifies a new product inserted alongside a matched product update. |
| L4 — database connection failure | Connection failure returns an error and no warehouse insert occurs; transient errors follow the bounded retry schedule. | `test_database_connection_failure_occurs_before_any_warehouse_insert` and `test_load_retry.py` retry tests. |
| L5 — invalid constraints | Duplicate keys, null required values, and orphan foreign keys are rejected with locators/reason codes, not cell values. | `test_duplicate_primary_key_is_rejected_with_a_locator_only`, `test_missing_required_stage_value_is_rejected_with_a_locator_only`, and `test_orphan_foreign_key_is_rejected_without_exposing_row_values`. |
| L6 — valid staged rows | Valid rows pass pre-insert checks; new keys are insertable, matched keys are updateable, and full-snapshot count/value checks pass. | `test_valid_staging_rows_pass_all_preinsert_integrity_checks`, `test_existing_rows_are_updated_and_new_rows_alone_are_inserted`, `test_mocked_load_attempt_stages_expected_record_and_returns_success`, and `test_postload_validation_passes_all_six_critical_checks`. |
| L7 — insertion failure | Insert failure is surfaced as a nonzero CLI result and the transaction context rolls back. | `test_insertion_failure_triggers_transaction_rollback` and `test_cli_returns_failure_response_for_an_insertion_error`. |
| L8 — successful insert | A mocked connection receives the expected staged record and parameterized INSERT, then the load attempt returns `SUCCESS` with reconciled counts. | `test_mocked_load_attempt_stages_expected_record_and_returns_success` verifies the staged product record, all nine target INSERTs, batch parameter, exact row counts, L-PRE-11, and final `SUCCESS`; `test_warehouse_insert_uses_parameterized_batch_and_reports_inserted_rows` checks the insertion helper independently. |
| BAT405 L-PRE-11 — empty output review | A zero-row target dataset must have an exact reviewer acknowledgment in the approved handover; missing/mismatched evidence fails before load. | `test_empty_datasets_require_matching_reviewer_acknowledgment`; Stage 2 V-12 behavior is exercised by `test_full_snapshot_package_publishes_approved_outputs_and_state`. |

## CI boundary

`.github/workflows/tests.yml` runs compile checks and the database-independent unit suite on push, pull request, or manual dispatch. It does not create a PostgreSQL database, load client data, or prove production/business acceptance. Those are separate, explicitly gated E2E and operational checks.
