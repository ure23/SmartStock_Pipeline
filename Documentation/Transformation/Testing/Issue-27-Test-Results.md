# Stage 2 Transformation — Test Results (Issue #27)

**Run date:** 2026-12-10
**Scope:** Repository automated tests using synthetic fixtures only. No client or production dataset was processed. Business mappings and thresholds are test configuration values, not approvals.

## Reproduction

```bash
.venv/bin/python -m unittest tests.test_transform -v
.venv/bin/python -m unittest discover -s tests -v
.venv/bin/python -m compileall -q smartstock_pipeline scripts tests
git diff --check
```

**Observed results:** focused Stage 2 transformation suite: **14 tests passed**; full repository suite: **99 tests passed**. Python compilation and `git diff --check` completed successfully.

## Synthetic sample cases

The tests build restricted handover packages with headers for all five Stage 1 CSV inputs and approved synthetic run markers.

| Input | Sample rows (abbreviated) | Expected/observed behavior |
|---|---|---|
| Valid full snapshot | Product `1` named `  Glass  `; order `1` with status ` delivered `; order item `1` for product/order `1`, quantity `1`, unit price `10.00`; empty inventory and stock-movement tables | Approved output; normalized product name `Glass`, order status `DELIVERED`, monthly sales `10.00`; zero quarantined rows. |
| Invalid order status | One valid product and one order with an unmapped status (`mystery`) | One order row quarantined under `C-07`; profile issue `P-08`; status `MANUAL REVIEW`; no `handover_ready.json`. The mapping is not guessed. |
| Invalid handover marker | Synthetic `handover_ready.json` run ID differs from the extraction/acceptance run ID | Fails before publishing the output directory; a failed run log is written with `run_started` and `run_failed` events, validation status `FAIL`, and output marked unavailable. |

The sample values above are deliberately synthetic test values, not measured client-data quality or an approved business mapping.

## Output and validation checks

The passing full-snapshot package test verifies all nine manifest datasets, output headers and checksums, the validation report (`PASS`, all checks passing), restricted output modes, transformation manifest/run logs, and an empty `quarantine.csv`. It also asserts representative values in `dim_product.csv`, `dim_order.csv`, and `agg_monthly_order_sales.csv`.

The quarantine test verifies lineage fields (`run_id` and `parent_run_id`) in the quarantined row and confirms the ready marker is withheld. Additional transformation tests cover invalid numeric/date/reference fields, duplicate keys, incremental update/replay/deletion handling, historical aggregate recomputation, and validation failures for deliberately corrupted aggregates.

## Screenshots

These PNGs are rendered evidence cards derived from the named passing synthetic test assertions. Stage 2 is a command-line pipeline, so they are summaries of automated test evidence, not screenshots of a production UI or client data.

- [Successful full-snapshot case](stage2-success-synthetic.png)
- [Invalid-row quarantine/manual-review case](stage2-quarantine-synthetic.png)

## Issues and resolution

No unexpected implementation issue was observed during this test run. Deliberately invalid inputs produced the expected quarantine/manual-review or fail-closed outcomes; no business defaults were introduced.

## Limitations

This report demonstrates repository behavior on synthetic fixtures only. It does not establish client-data completeness, production acceptance, or business approval. Real-data profiling still requires authorized client input and approved order/movement mappings and source/reporting timezone.
