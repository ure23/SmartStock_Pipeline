# SmartStock independent SQA test cases

Target baseline: `3791488` (Stage 1 extraction and Stage 2 transformation). This suite uses Python's standard `unittest` framework, the project's public entry points, real disposable PostgreSQL 16, and synthetic data. The original developer tests remain separate in `tests/`.

## Run on Windows

From the repository root with Docker Desktop running Linux containers:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\sqa_tests\run_sqa.ps1
```

The process-only execution policy setting allows the local runner to execute without changing machine settings. The runner creates an isolated database container with no host port, a random database name and credentials, and a database guard. It archives committed source, mounts the new test files read-only, runs the suite, saves a uniquely named log outside the repository, and removes the disposable environment. It rejects tracked source changes to prevent testing an unintended revision. No actual client data or `.env` is used.

## Test inventory (25 planned test methods)

| ID | Expected result |
| --- | --- |
| E001 | Exact headers, 13 rows, and all typed source values reconcile |
| E002 | Null serialization, Unicode, quotes, multiline text and timestamp precision preserved |
| E003 | Unconstrained numeric total and fractional quantity preserved at extraction |
| E004 | All empty source tables produce header-only exports |
| T001 | Trim text, preserve printable characters, calculate line totals and join dates/status |
| T002 | Cancelled orders excluded from sales/demand; no double counting; threshold boundary correct |
| T003 | Stock classification matches zero, equal, above and absent reorder thresholds |
| T004 | UTC-to-Manila conversion crosses month; IN/OUT and annual IN totals reconcile |
| T005 | All nine output datasets present; manifest counts and checksums match; permissions restricted |
| Q001 | Duplicate primary key detected |
| Q002 | Orphan foreign key detected |
| Q003 | Integer overflow detected |
| Q004 | Missing CSV record detected against live database |
| Q005 | Missing ready marker prevents transformation output |
| Q006 | Manifest count mismatch prevents transformation output |
| Q007 | Negative price quarantined; above-threshold batch held; state not advanced |
| Q008 | Eligible order/line total mismatch requires review; state not advanced |
| I001 | Actual incremental Extraction handover lineage matches Transformation state and marker |
| I002 | Updated order month and deleted item recompute cumulative aggregates |
| I003 | Unchanged delta yields identical business dataset hashes |
| I004 | Existing Transformation output cannot be overwritten |
| P001 | 5,000 source rows extract and reconcile; duration recorded |
| P002 | 50,000 source rows extract and reconcile; duration recorded |
| P003 | 250,000 source rows extract and reconcile; duration recorded |
| P004 | Repeated full snapshot CSV hashes match |

The configured status codes, time zones, rejection threshold, and movement classification threshold are **synthetic test assumptions**, not confirmed business settings. The workload sizes are exploratory benchmarks, not agreed performance targets. A passing workload case establishes successful extraction/reconciliation, not SLA compliance. The suite does not exercise Stage 3 Loading (not implemented at the target baseline), live production data, or every possible requirement. Test failures should be documented and investigated, not hidden or patched in production code. The 87 original tests are not included in the count of 25 independent methods.

Generated suite has been syntax checked; actual results require execution against the repository in Docker. Do not claim a pass until the log confirms it.
