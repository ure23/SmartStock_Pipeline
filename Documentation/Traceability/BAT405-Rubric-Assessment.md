# SmartStock ETL — Four-PDF Rubric Assessment

- **Assessment date:** 2026-12-13
- **ETL checkout:** `/root/tmp/SmartStock_Pipeline-etl-rubric`
- **Branch:** `codie/etl-rubric-remediation`
- **Assessment base:** published commit `24d36e0c44845400f00d5ebc447bb50224f788d0`, plus the local remediation changes present when this assessment was prepared; those changes were unpushed at that assessment point.

## Executive scores

| Rubric | Scale / maximum | Score | Normalized |
|---|---:|---:|---:|
| BAT405 Midterm — Stage 1 & 2 documentation, 20 criteria | 0–2 / 40 | **40/40** | **100%** |
| BAT405 Final — Stage 3 documentation, 10 criteria | 0–1 / 10 | **10/10** | **100%** |
| BAT405 Final — repository, issues, presentation, roles, and implementation, 14 criteria | 0–1 / 14 | **13.5/14** | **96.43%** |
| BAT405 Final — Stage 3 plus repository criteria | 0–1 / 24 | **23.5/24** | **97.92%** |
| Final Project SQA and IT414 — same 19 unit-test cases | 0–1 / 19 | **19/19 each** | **100% each** |

The SQA and IT414 PDFs assess the same 19 test cases, so the shared case matrix below is scored once and reported under both rubrics. **No combined overall score is calculated:** the PDFs use different scales, overlap on the test cases, and provide no combined weighting.

## Scope and evidence boundary

All four attached PDFs were read locally; their text layers covered all pages (BAT405 Midterm 3 pages, BAT405 Final 3, Final Project SQA 6, IT414 Final 2). The ETL assessment uses the exact Python branch above; BAT405 Final criterion 11 is assessed against the separate React Capstone dashboard checkout. Existing dirty files in both checkouts were preserved.

The current local unit suite passed **138 tests**; `compileall` and `git diff --check` passed. Current-branch PostgreSQL E2E also passed for both the full Stage 1→Stage 2→Stage 3 handover/readback and the Stage 3 loader's matched-update/new-insert/stale-delete reconciliation; each run used synthetic fixtures and a disposable database that the script verified was removed. The published base commit has an earlier successful GitHub Actions run (**49037093079**); this local revision has no Actions result because it has not been pushed. No client-derived data or external acceptance is claimed.

GitHub issue audit: **28/28 issues closed**; every issue has acceptance-criteria text and a direct commit/PR reference; **32 distinct direct commit references were verified** against GitHub. A repository-wide test-header check found **16/16 test modules** include author, date, suite, and description; AI-assisted additions are separately identified in the headers.

## BAT405 Midterm — Stage 1 and Stage 2 documentation

Scoring: 2 = full, 1 = partial, 0 = missing. Evidence is repository documentation/implementation, not a client-data profile or approval.

| # | Criterion | Score | Evidence and assessment |
|---:|---|---:|---|
| 1 | Source, purpose, DBMS/file format | 2/2 | `Documentation/Extraction/extraction.md` §§1.1–1.2 names SmartStock/PostgreSQL and the analytics purpose. |
| 2 | Extraction method, schedule, window logic | 2/2 | `extraction.md` §§1.3–1.4 documents baseline plus content-hash deltas, tombstones, Python/SQL, daily 02:00 Asia/Manila schedule, and the run-to-run window. |
| 3 | Relevant tables, columns, types, keys, relationships, reasons | 2/2 | `extraction.md` §§2.1–2.6 lists five table contracts, types, keys/relationships, and inclusion reasons; matches `db/schema.sql`. |
| 4 | Named validation checks with targets, purposes, pass criteria | 2/2 | `extraction.md` §3.1 gives measurable connection, schema, key, count, completeness, and interruption checks. |
| 5 | Connectivity, required tables/columns, PK uniqueness, counts | 2/2 | `extraction.md` §3.1 and `smartstock_pipeline/validate_contract.py`; corresponding contract tests. |
| 6 | Extraction log fields and monitoring/audit/recovery use | 2/2 | `extraction.md` §4 and `smartstock_pipeline/run_metadata.py` cover run/table, times, status, read/extracted/rejected counts, validation, errors, and use. |
| 7 | Retention, storage, access, archive, deletion | 2/2 | `extraction.md` §5 specifies 30-day minimum successful-log cleanup, owner-only storage, preservation, and deletion rules; `tests/test_run_metadata.py` covers permissions/retention. |
| 8 | Source-to-standard mapping, names, schema-change behavior | 2/2 | `extraction.md` §6 maps columns, naming, types, and schema drift; `validate_contract.py` enforces the contracts. |
| 9 | Auto/manual/reject acceptance, actions, owner, handover | 2/2 | `extraction.md` §7 documents decisions, reviewer, hold/reject actions, lineage, and ready-marker rules; `acceptance.py` implements them. |
| 10 | Source-specific issues, cause/impact/mitigation, stage boundary | 2/2 | `extraction.md` §8 covers connection, schema, hash state, duplicates, CSV, and interruption without moving cleaning into Stage 1. |
| 11 | Stage 2 references Stage 1 handover and lineage | 2/2 | `Documentation/Transformation/Transformation.md` §1 identifies handover files, parent run, batch window, marker, and approval. |
| 12 | Rerun and idempotency mechanism | 2/2 | `Transformation.md` §1.2 and incremental-state rules; `tests/test_transform.py` covers replays, updates, and recomputation. |
| 13 | Profile issue/table/column/type/sample/count/percent/treatment | 2/2 | `Transformation.md` §2 provides synthetic-labeled profiles and treatments; `transform.py::_profile` and profile tests produce value-free metrics. Empty inputs are listed separately for review. |
| 14 | Cleaning rules have IDs, targets, conditions, actions, reasons, trace | 2/2 | `Transformation.md` §3 maps C-rules to P-findings and tests. |
| 15 | Nulls, duplicates, whitespace, invalids, orphans | 2/2 | `Transformation.md` §§3.1–3.2: duplicate source keys fail closed; if an output-key defect occurs, every duplicate-key copy is excluded from the rejected review CSV, V-02 fails, no winner is selected, and no ready marker is written. |
| 16 | Types, dates/time zones, precision, code maps, conversion failures | 2/2 | `Transformation.md` §4 states conversions, precision, mappings, timezone handling, and quarantine behavior. |
| 17 | Business rules with IDs, logic, output, reason, exclusions | 2/2 | `Transformation.md` §5 defines B-rules, outputs, exclusions, and unresolved status/movement mapping boundaries. |
| 18 | Transformed contract, keys, prefixes, mappings distinct from extraction | 2/2 | `Transformation.md` §6 specifies nine dim/fact/aggregate outputs, keys, types, prefixes, and source-to-target mapping. |
| 19 | Reconciliation, uniqueness, RI, business checks, severity | 2/2 | `Transformation.md` §7 defines V-01–V-12 with measurable conditions and severity; unit tests exercise them. |
| 20 | Rejected counts/log/quarantine fields and rejection threshold | 2/2 | `Transformation.md` §§8–10 documents `quarantine.csv` with batch/run/rule/reason lineage, rejection counts, and the adopted 1% review threshold. |

**Subtotal: 40/40.** This is a documentation/implementation-contract score; it does not assert client-data quality or business approval.

## BAT405 Final — Stage 3 Data Load

Scoring: 1 = full, 0.5 = partial, 0 = missing.

| # | Criterion | Score | Evidence and assessment |
|---:|---|---:|---|
| 1 | Input package, transformation run, batch, window | 1/1 | `Documentation/Data Load Documentation/DataLoad.md` §1.1 specifies approved nine-file cumulative handover and lineage/window. |
| 2 | Target purpose, DBMS, database/schema | 1/1 | `DataLoad.md` §1.2: SmartStock Analytics Warehouse, PostgreSQL, `smartstock_pipeline`, `warehouse`, `pipeline_audit`. |
| 3 | Tool, cadence, write method | 1/1 | `DataLoad.md` §1.3 documents the CLI, manual per-approved-package cadence, COPY/SQL, and full-snapshot strategy. |
| 4 | Table type/purpose/keys/constraints | 1/1 | `DataLoad.md` §§2.1–2.2 and `db/warehouse_schema.sql` document all nine analytical targets, purposes, PK/FK/check constraints. |
| 5 | Load type, write logic, match keys, change handling | 1/1 | `DataLoad.md` §§2.4 and 3.1–3.2 defines a full cumulative snapshot reconciliation: delete absent keys, update matched keys in place, insert new keys only; Type 1 dimensions and no Type 2 history are claimed. PostgreSQL E2E verifies this path. |
| 6 | Dimension-before-fact order and missing-dimension behavior | 1/1 | `DataLoad.md` §3.2–3.3 states missing dimensions are rejected and lists dependency order; `_validate_rows` enforces FK checks. |
| 7 | Required pre-load validations | 1/1 | `DataLoad.md` §4 and `load_pipeline.py` cover connection/permissions, schema, approved handover, checksums/counts, caller-supplied storage reserve, duplicate batch/order, lock, and L-PRE-11 exact zero-row review evidence. |
| 8 | Required post-load checks and severity | 1/1 | `DataLoad.md` §5 and `load_pipeline.py::_postload_checks` cover reconciliation, uniqueness/null keys, FKs, required values, amount/quantity checks; critical severity recorded. |
| 9 | Audit fields and their uses | 1/1 | `DataLoad.md` §6 and `db/warehouse_schema.sql` specify run/batch/table/count/status/times/errors/code version, monitoring, lineage, recovery, and permissions. |
| 10 | Transaction/rollback, rerun, decisions, realistic problems | 1/1 | `DataLoad.md` §§3–9 documents atomic full-snapshot reconciliation, rollback, duplicate skip, retries, APPROVED/MANUAL REVIEW/REJECTED, and mitigations without adding extraction/transformation work. |

**Subtotal: 10/10.** This rubric’s ten written criteria are met. `L-PRE-11` is enforced through the Stage 2 reviewer record and Stage 3 count/acceptance check. The current-branch PostgreSQL E2E passed; the storage reserve remains caller-supplied and is not scored as an approved deployment setting.

## BAT405 Final — Repository and project evidence

Scoring: 1 = full, 0.5 = partial, 0 = missing.

| # | Criterion | Score | Evidence and assessment |
|---:|---|---:|---|
| 1 | Repository organization, `.gitignore`, no raw dumps/credentials | 1/1 | ETL tree is compact; `.gitignore` excludes `.env`, logs, and virtualenvs; tracked-path audit found no raw data/credential-like files and no credential-assignment matches. |
| 2 | README setup and load-stage instructions | 1/1 | `README.md` has environment setup, Stage 1–3 commands, storage arguments, and safe E2E boundaries. |
| 3 | Meaningful commit history | 1/1 | Branch history contains ordered, scoped ETL/doc/test commits; no history rewrite was performed. |
| 4 | Clear issue titles/descriptions/acceptance criteria | 1/1 | GitHub issues #1–#28 have clear titles/descriptions and acceptance-criteria text. |
| 5 | Issue-to-commit/PR links and closure | 1/1 | 28/28 are CLOSED; each has a direct commit/PR link; 32 unique commit links were verified remotely. |
| 6 | Issue/code alignment and major code traceability | 1/1 | `Documentation/Traceability/BAT405-Issue-Traceability.md` maps #1–#28 to implementation, tests, and evidence. |
| 7 | Readable code, no debug residue/credentials | 1/1 | Targeted scan found no credential-like assignments or debug breakpoints; secrets/config files are ignored and not tracked. |
| 8 | Markdown documentation matches implementation | 1/1 | Stage 1–3 docs and test map were reconciled with code; the Stage 2 empty-table profile and Stage 3 empty-acknowledgment boundary are stated accurately. |
| 9 | Database design and ERD | 1/1 | `db/warehouse_schema.sql`, `DataLoad.md` relationship diagram, and presentation identify target tables/keys; the diagram’s nine declared FK edges match DDL. |
| 10 | Presentation logic and database match | 1/1 | The nine-slide HTML deck follows source→extract→transform→load, matches the warehouse DDL, and now explains current full-snapshot reconciliation and current unit/E2E results. |
| 11 | Business-usable dashboard | 1/1 | The separate Capstone React checkout renders current active-order, in-transit, and low-stock KPIs, order-status counts, recent activity, quick actions, and separately sourced monthly reported amounts/top items with plain-language caveats (`frontend/src/pages/Dashboard.tsx:181–295`; `frontend/src/components/ImportedWorkbookDashboard.tsx:72–145`). Frontend suite: 17 files / 51 tests passed; TypeScript/Vite build passed. The checkout's unrelated dirty changes were preserved; no external acceptance is implied. |
| 12 | Team roles evidenced by work | 0.5/1 | Git history shows the inspected commits authored by Kim; GitHub has one assignee on 27 issues and one unassigned issue. No team-role roster maps every member to code/docs/issues, so the “each team member” portion cannot be verified or invented. |
| 13 | Validation, insert, rollback, rerun code behavior | 1/1 | Current local unit suite exercises validation, mocked new-only inserts, matched-row updates, rollback, failure response, retries, and exact success counts. Current-branch PostgreSQL E2E also passes. The published CI run remains for the earlier published base, not these local edits. |
| 14 | Full extraction→transformation→load with target readback | 1/1 | Current-branch `scripts/test_stage1_postgres_e2e.py` exercised the real Stage 1→Stage 2→Stage 3 chain and target count/value readback. `scripts/test_load_pipeline_postgres_e2e.py` additionally verified stale-key deletion, matched-row update, new-key insert, audit counts, and prior-state preservation on failure. Both use synthetic fixtures and disposable databases. |

**Subtotal: 13.5/14 (96.43%).** Criterion 12 remains partial because the exact team roster/role assignments are not present in the rubric attachments, repository, issues, or project notes.

## Final Project SQA / IT414 — shared 19-case unit-test matrix

The IT414 PDF provides the 1 / 0.5 / 0 scale used here. All listed test modules carry author/date/suite/description headers; AI-assisted additions are disclosed. Both PDFs contain the same 19 cases, so each score below applies to both rubrics.

| Case | Author metadata | Score (both) | Test evidence and assessment |
|---|---|---:|---|
| E1 — valid mocked retrieval preserves values | Kim Eduard Saludes; AI additions identified in header | 1/1 | Exporter tests verify contract output, IDs, and unchanged source values. |
| E2 — excessive missing-value completeness | Kim Eduard Saludes; AI additions identified in header | 1/1 | `test_missing_required_values_above_existing_rejection_threshold_hold_for_review` asserts 2/100 blank required product names, V-10 `FAIL` with `REVIEW` severity, the exact 1% threshold/rate, `MANUAL REVIEW`, and no ready marker. The separate inclusive-boundary test exercises exactly 1%. This uses the existing rejected-row rule; no per-column threshold was invented. |
| E3 — inconsistent date text in an ID | Kim Eduard Saludes; AI additions identified in header | 1/1 | `test_date_text_in_an_integer_primary_key_is_rejected_without_echoing_it`. |
| E4 — valid, complete, consistent extraction data | Kim Eduard Saludes; AI additions identified in header | 1/1 | CSV contract, schema, FK, and atomic handover tests cover success paths. |
| E5 — empty source when records are required | Kim Eduard Saludes; AI additions identified in header | 1/1 | `run_pipeline` accepts an explicit `required_row_tables` contract (CLI: repeat `--require-rows <table>`); `test_empty_source_fails_only_when_rows_are_required_by_the_configured_contract` verifies the zero-row validation error, failed run log, and no published batch. Empty optional tables remain valid by default; Stage 2 separately requires review for zero-row outputs. |
| T1 — valid transformation output | Kim Eduard Saludes; AI additions identified in header | 1/1 | Transformation tests verify outputs, aggregates, reconciliation, and package publication. |
| T2 — missing/NULL handling | Kim Eduard Saludes; AI additions identified in header | 1/1 | Blank required product names are quarantined; no placeholder is fabricated. |
| T3 — type conversion without meaning loss | Kim Eduard Saludes; AI additions identified in header | 1/1 | Decimal, fractional quantity, integer, date/time, and timezone tests cover conversions. |
| T4 — format standardization | Kim Eduard Saludes; AI additions identified in header | 1/1 | Tests cover whitespace and explicitly configured status/movement mappings. |
| T5 — invalid/unconvertible values | Kim Eduard Saludes; AI additions identified in header | 1/1 | Invalid domains and unmapped codes are rejected/quarantined with lineage. |
| T6 — duplicates return only eligible rows | Kim Eduard Saludes; AI additions identified in header | 1/1 | `test_duplicate_key_partition_excludes_every_copy_without_selecting_a_winner` and `test_rejected_review_output_excludes_all_duplicate_key_copies` prove unique rows remain in the rejected review artifact, every copy of a duplicated key is excluded, V-02 remains critical failure, cumulative state is unchanged, and no ready marker is produced. |
| L1 — target schema match | Kim Eduard Saludes; AI additions identified in header | 1/1 | Mocked catalog test checks all nine target tables, columns, and types. |
| L2 — existing records excluded from insertion | Kim Eduard Saludes; AI additions identified in header | 1/1 | `_update_staged_dataset` updates matched keys; `_insert_staged_dataset` uses a `NOT EXISTS` target-key anti-join. Unit SQL tests plus PostgreSQL E2E verify existing product ID 1 is updated (not inserted) and stale ID 2 is deleted. |
| L3 — only new records returned as insertable | Kim Eduard Saludes; AI additions identified in header | 1/1 | The staged INSERT selects only keys absent from the target. The current-branch PostgreSQL E2E verifies new product ID 3 is inserted while matched ID 1 is updated and audit counts reconcile. |
| L4 — connection failure/no insert | Kim Eduard Saludes; AI additions identified in header | 1/1 | Mocked connection failure is surfaced before warehouse insertion; retry classification is tested. |
| L5 — duplicate/null/orphan constraints | Kim Eduard Saludes; AI additions identified in header | 1/1 | Unit tests cover duplicate primary keys, required nulls, and orphan FKs with safe locators/reason codes. |
| L6 — valid rows pass and are insertable | Kim Eduard Saludes; AI additions identified in header | 1/1 | Mocked validation returns no rejections; valid new rows enter the INSERT candidate, matched rows enter the UPDATE path, and all six post-load checks pass with reconciled snapshot counts. |
| L7 — insert failure/error response/rollback | Kim Eduard Saludes; AI additions identified in header | 1/1 | `test_insertion_failure_triggers_transaction_rollback` and `test_cli_returns_failure_response_for_an_insertion_error` cover transaction rollback and nonzero CLI response. |
| L8 — expected insert and success response | Kim Eduard Saludes; AI additions identified in header | 1/1 | `test_mocked_load_attempt_stages_expected_record_and_returns_success` uses a fake database connection/cursor, verifies the synthetic product record reaches COPY, the nine target reconciliation queries, the new-only INSERT predicate, batch parameter, reconciled counts, L-PRE-11 PASS, and final `SUCCESS`. No real database is touched by this unit test. |

**Subtotal: 19/19 (100%) under each test rubric.** The same case set is not counted twice in any combined total.

## Remediation in this branch

- Added `profile_report.json.empty_tables_needing_review` so an empty source table is visible without fabricating data or inventing a per-table requiredness rule.
- Added Stage 2 V-12 / Stage 3 L-PRE-11: zero-row final outputs now hold for review until the exact empty dataset list, reviewer, and short note are recorded and verified against the handover counts.
- Added a missing-required-value test at the existing 1% rejection threshold and a CLI-level loader failure-response test; updated the unit-test map and Stage 2/3 documentation accordingly.
- Updated the presentation and issue-traceability evidence with current unit and end-to-end results, while scoping the earlier Actions run to its published base.
- Added an opt-in Stage 1 `--require-rows` check; only caller-declared source-contract tables are required to be non-empty, so no default table policy is invented.
- Changed Stage 3 to full-snapshot key reconciliation: delete keys absent from the snapshot, update matched keys in place, and insert only new keys; added unit SQL and current PostgreSQL E2E coverage for stale, matched, and new records.
- Added Stage 2 duplicate-output quarantine for rejected review artifacts: all copies of a duplicate key are excluded, V-02 remains critical, and no handover-ready marker or state advancement is allowed.
- Added an integrated mocked Stage 3 load-success test that verifies staged record bytes, target reconciliation statements, row counts, and the returned success result.
- Added this criterion-by-criterion scorecard and linked it from the README.

## Remaining score gap — BAT405 Final criterion 12

BAT405 Final repository criterion 12 remains at 0.5/1. GitHub issues assign work to one account, the inspected commits have one author, AFFiNE issue notes use that same account, and the PDFs leave group names blank; no source identifies every team member and their assigned role. The missing roster/role map cannot be inferred or fabricated. The technical SQA and IT414 cases are now 19/19 each.
