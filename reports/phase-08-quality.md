# Phase 8 — Data Quality and Reliability

**Project:** CivicFlow
**Status:** Completed
**AWS Region:** us-east-1

## 1. Implementation

Phase 8 adds the quality-and-publish DAG from Part E. It also closes the reliability gaps found when checking section 8 of the assignment (retries, timeouts, observability).

```
nyc311_ingest ──raw_311──► nyc311_transform ──daily_311_metrics──► nyc311_quality
                                                                     resolve_dates
                                                                     check_and_publish (per date)
                                                                       run_quality_checks
                                                                       publish ──► published/created_date=D/_READY.json
```

### Quality DAG (`dags/nyc311_quality.py`, `dags/common/quality.py`)

| Item | Behaviour |
|---|---|
| Trigger | `daily_311_metrics`; dates come from the event's `partition_dates`, or from a manual `dates` param |
| Per date | A mapped task group, `check_and_publish`, so a failed date blocks only its own publish |
| `run_quality_checks` | Deletes the date's old marker, downloads raw, curated and the 5 gold tables it needs (about 10 MB), runs the checks with pyarrow, and logs PASS or FAIL per check |
| On fail | Raises `AirflowFailException` (no retry, because the data will not change), which fires `NYC311_ALERT`; publish becomes `upstream_failed` |
| `publish` | Writes `_READY.json` with the check results, the flagged-row counts, the time and the run ID |
| Settings | `max_active_runs=32` (same reason as the transform); check task: 2 retries for S3 errors and a 15-minute limit |

### Checks

| # | Check | Fails when |
|---|---|---|
| 0 | `partitions_exist` | No raw or no curated files for the date |
| 1 | `row_count_in_bounds` | Curated rows are outside `quality_min_rows`..`quality_max_rows` (3,000..20,000) |
| 2 | `no_rows_lost` | Curated rows ≠ distinct raw `unique_key` |
| 3 | `no_null_keys` | Any empty `unique_key` or `created_timestamp` |
| 4 | `no_duplicate_keys` | Any repeated `unique_key` |
| 5 | `rows_on_partition_day` | Any `created_timestamp` outside the New York day (DST-aware) |
| 6 | `gold_totals_match_curated` | Totals by type, agency and borough, the status-mix total, or the trend's `request_count` ≠ curated rows |
| 7 | `known_boroughs` | A borough outside the 5 boroughs and UNSPECIFIED |

The cleaning flags (`negative_resolution_time`, `closed_without_closed_date` and others) are counted in the marker but do not block publishing.

### Reliability fixes

| Fix | Where | Change |
|---|---|---|
| Per-request retry | `dags/common/socrata.py` | Every SODA call retries up to 5 times on 429 and 5xx errors, with backoff of 2, 4, 8 and 16 s (capped at 120 s), and follows `Retry-After`; then the task retry takes over |
| Ingest time limit | `dags/nyc311_ingest.py` | `execution_timeout=30 min` |
| Quality time limit | `dags/nyc311_quality.py` | `execution_timeout=15 min` |
| EMR job time limit | `dags/nyc311_transform.py` | `executionTimeoutMinutes=60`, sent with every job and worked out from the waiter (30 s × 120) |

### Infrastructure and configuration

| Change | Where |
|---|---|
| `pyarrow` installed on MWAA (25.0.0, set by the Airflow 3.3.1 constraints) | `mwaa/requirements.txt` via Terraform |
| MWAA role can read `curated/*` and `gold/*`, and read, write and delete `published/*` | `infra/terraform/iam.tf` |
| `quality_min_rows` and `quality_max_rows` in `nyc311_config` | `mwaa/variables.example.json`, `mwaa/connections.md` |
| pyarrow 25.0.0 for local tests | `pyproject.toml` (dev group), `uv.lock` |

## 2. Engineering Challenges and Bottlenecks

### CH-01 — Is pyarrow installed on MWAA?

pyarrow is in Airflow's tested-version list, but no default MWAA package depends on it. I declared it in `requirements.txt` instead of relying on it being there. Applying the change took 19m53s on `mw1.micro`. The DAG imports pyarrow only inside the task, so the DAG would still load if pyarrow were missing.

### CH-02 — Timestamps in the Parquet files

Spark writes `created_timestamp` as INT96. pyarrow reads that as a timestamp with no time zone, but the value is UTC. The day check therefore converts the New York day boundaries to UTC (05:00..05:00 in winter) rather than reading the values as local time.

### CH-03 — A 429 meant downloading the whole day again

Before the fix, a 429 on any page failed the whole task, and the retry started again from page 1. A local fake server proved it: page 1 succeeded, page 2 returned 429, and the task raised `HTTPError`.

### CH-04 — Permissions found while testing

The MWAA role could only touch `raw/*`. Without the new statements, the quality DAG would have failed with AccessDenied. I found this before deploying by reading `iam.tf`.

### CH-05 — The EMR operator hides the real error

In deferrable mode, the Amazon provider on MWAA (9.34.0) sends `{"status": "failure", "message": ...}` when a job fails or the wait times out. That event has no `job_details` field. `execute_complete` then logs `Cancelling EMR Serverless job None` and raises `KeyError('job_details')`. The task still failed, retried and alerted, but there were two problems:
- the alert showed the KeyError instead of the job ID and the Spark error;
- a job still running when Airflow's wait ran out would never have been cancelled. Only the new 60-minute EMR limit would have stopped it.

**Fix:** `EmrServerlessJobOperator` in `dags/common/emr.py` saves the job ID to XCom before deferring. This is needed because `execute_complete` runs in a fresh operator that no longer knows the ID. On any event other than success, the wrapper cancels the job (ignoring the error AWS returns for a job that has already finished) and raises `EMR Serverless job <id> failed: <EMR message>`. The success path is unchanged.

## 3. Engineering Decisions and Tradeoffs

| Decision | Alternative | Reason |
|---|---|---|
| Checks in the Airflow worker (pyarrow) | A Spark job on EMR | One day is about 10 MB; a few seconds and free, versus about 2 minutes plus EMR cost |
| Fixed row-count limits in a Variable | A percentage of the 7-day average | The 7-day average is unreliable with little history (2026-12-26 has 1 day in its window) |
| Ready marker `_READY.json` | Summary table | Simpler; it satisfies the "publish only on pass" rule, and the marker records the check results |
| Delete the marker before checking | Delete only on failure | A crash in the middle of the checks cannot leave an old pass in place |
| Mapped task group per date | One task for all dates | One bad date does not block the other dates |
| `AirflowFailException` on a failed check | Normal exception with retries | Retrying unchanged data wastes time and delays the alert |
| Flags reported, not blocking | Block on flagged rows | The flags describe source data quality, not pipeline errors; every January day has some |
| Retry at both request and task level | Task-level retry only | Keeps the pages already downloaded; the task retry still covers longer outages |
| Wrap the EMR operator (`common/emr.py`) | Document the provider KeyError | The alert must name the job and the error, and a job that outlived the wait must be cancelled; the wrapper is about 30 lines |

## 4. Validation Results

### Local and S3 (no MWAA)

| Test | Result |
|---|---|
| DAG loads; no Variable or Connection reads while loading | ✅ |
| Real data from S3: all 31 January 2024 days and 2026-12-26 | 32/32 passed |
| Broken copies: limits, duplicate, lost row, null key, wrong day, unknown borough, missing gold table, missing curated | 8/8 caught by the expected check |
| One 429 on page 2 (fake server) | Page 2 retried; all 5 records returned (requests by offset: 0, 2, 2, 4) |
| Page 2 always 429 | 1 try + 5 retries, then `HTTPError` passed on to the task retry |
| Live SODA API through the new client | 2024-01-03 count 9,534 (unchanged); readiness query works |

### MWAA end to end

| Test | Result |
|---|---|
| Deploy | 0 import errors; `nyc311_quality` loaded and unpaused |
| **Passing:** backfill of 2024-01-10 | Ingest, transform and quality succeeded (4.1 min to the transform); 7/7 checks passed on 11,032 rows; `_READY.json` published |
| EMR time limit | The job `nyc311-transform-2024-01-10` shows `executionTimeoutMinutes = 60` |
| **Failing:** manual quality run on 2023-06-15 (no data) | `partitions_exist` failed on try 1 with no retry; publish was `upstream_failed`; no marker written |
| **Transform failure:** manual transform run on 2023-06-15 | EMR failed 3 times (`PATH_NOT_FOUND`), 5 minutes apart; nothing written to raw, curated or gold |
| `NYC311_ALERT` in CloudWatch | Found for quality (try 1) and transform (try 3). Before the fix the transform alert read `KeyError('job_details')` (CH-05) |
| Wrapper unit tests (local, mocked hook) | 4/4: job ID saved before deferring; the failure names the job and the EMR error; the cancel is attempted with the saved ID; a rejected cancel still raises the clear error; success still returns the job ID |
| **Wrapper on MWAA, failure:** manual transform run on 2023-06-15 | 3 tries, then `NYC311_ALERT … exception=AirflowException('EMR Serverless job 00gbdn16… failed: Serverless Job failed: FAILED - … FileNotFoundException … raw/dt=2023-06-15')` |
| **Wrapper on MWAA, success:** manual transform run on 2024-01-10 | `run_spark` succeeded; the `daily_311_metrics` event carries the EMR job ID; the quality run it triggered passed |
| Task logs in CloudWatch | The 2026-12-26 ingest log shows the pages, the validation of 8,602 records and the upload |

Marker example (2024-01-10, abridged): `"passed": true`, 7 checks, `"flagged_rows": {"negative_resolution_time": 1, "closed_without_closed_date": 47}`.

### Flagged rows in January 2024 (reported, not blocking)

| Flag | Range per day |
|---|---|
| `closed_without_closed_date` | 13–86 |
| `negative_resolution_time` | 0–23 |

## 5. Known Limitations and Next Steps

- **Wrapper tied to provider 9.34.0 (CH-05):** if a later provider version fixes the failure event, the wrapper still works (it reads `job_details` when present), but it should then be removed.
- **Untested timeouts:** the time limits (30 min ingest, 15 min quality, 60 min EMR) are configured and the EMR one is confirmed on a real job, but none was forced to trigger.
- **429 on MWAA:** the retry was proven locally; a real 429 cannot be forced against the live API.
- **Fixed limits:** the row-count limits need a manual update if volumes change a lot.
- **Backfilled dates:** the January 2024 dates from Phase 7 have no marker, because the quality DAG did not exist then. Only 2024-01-10 is published. A backfill or a manual quality run with those dates would publish them.
- **Alerts:** the alert is still a log line; there is no email or chat notification.
- **Next:** Phase 9, a static dashboard of the gold tables.

## 6. Interview Preparation

1. Why is the quality gate a separate DAG triggered by an asset instead of a task at the end of the transform?
2. How does the quality DAG know which dates to check?
3. Why delete the ready marker before running the checks?
4. Why use a mapped task group instead of one task for all dates?
5. Why does a failed check raise `AirflowFailException` instead of a normal exception?
6. What is the difference between a check failure and an S3 failure in this DAG?
7. Why run the checks in Airflow with pyarrow and not on EMR?
8. How would you choose row-count limits, and what are the weaknesses of fixed limits?
9. Why compare curated rows with distinct raw keys rather than raw rows?
10. How do you prove the gold tables are consistent with curated data?
11. Why did the day-boundary check need UTC conversion?
12. Why are flagged rows reported but not blocking?
13. What does a downstream user do with `_READY.json`?
14. How does a date that passed earlier stop looking published if a rerun fails?
15. What happens when a 429 arrives on page 5 of a download, before and after the fix?
16. Why keep both request-level and task-level retries?
17. What does `Retry-After` change in the retry behaviour?
18. Why set `execution_timeout` on ingest, and what does a hung task cost here?
19. Why set an EMR job time limit when Airflow already waits only an hour?
20. How do you prove the EMR time limit was applied?
21. How did you prove failure alerts reach CloudWatch?
22. What was wrong with the EMR operator's failure path, and how did you work around it?
23. Why must new DAGs on MWAA be unpaused, and what happens to asset events meanwhile?
24. Why did installing one Python package take 20 minutes on MWAA?
25. Which IAM permissions does the quality DAG need, and why not grant the whole bucket?
26. How would you add email alerts to this pipeline?
27. How would you publish the January dates that were backfilled before this DAG existed?

## Change Log

| What | Why |
|---|---|
| `dags/nyc311_quality.py` (new) | Part E quality and publish DAG |
| `dags/common/quality.py` (new) | Download and check logic, testable without Airflow |
| `dags/common/socrata.py`: `_get` with urllib3 `Retry` | Retry each request on 429/5xx (CH-03) |
| `dags/nyc311_ingest.py`: `execution_timeout` 30 min | A hung download must not hold a `socrata_pool` slot |
| `dags/nyc311_transform.py`: `executionTimeoutMinutes` 60 | EMR stops the job itself after the same hour Airflow waits |
| `dags/common/emr.py` (new): `EmrServerlessJobOperator`; used by `run_spark` | The provider failure path hid the job and its error, and skipped the cancel (CH-05) |
| `dags/common/config.py` docstring | Documents the quality limits |
| `infra/terraform/iam.tf`: `ReadProcessedData`, `PublishReadyMarkers` | The quality DAG reads curated and gold and writes markers (CH-04) |
| `mwaa/requirements.txt`: `pyarrow` | Parquet reads in the worker (CH-01) |
| `mwaa/variables.example.json`, `mwaa/connections.md` | Quality limits |
| `pyproject.toml`, `uv.lock`: pyarrow 25.0.0 (dev) | Local tests |
