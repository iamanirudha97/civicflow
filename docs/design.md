# CivicFlow — Design decisions

This page explains *why* the pipeline is built the way it is. [`README.md`](../README.md) covers what it does and how to run it.

## 1. State: where the pipeline's state lives

The pipeline keeps no state of its own. There is no "last loaded" watermark, no checkpoint table and no state file in S3.

| Question | Where the answer lives |
|---|---|
| Which day does a run load? | The Airflow data interval: run [D, D+1) in New York time loads day D |
| Which days did transform and quality process? | The asset event extra (`partition_date`, `partition_dates`), stored in the Airflow metadata DB |
| Has a day been loaded? | Whether its S3 partition exists |
| Is a day safe to use? | Whether `published/created_date=D/_READY.json` exists |
| Which EMR job built a day? | `emr_job_run_ids` in the `daily_311_metrics` event, and the `dag_run_id` in the marker |

**Why:** every run is a pure function of its date. Re-running a date therefore needs no clean-up and no state repair, and a backfill is just more dates. The only state is Airflow's own run history.

**Tradeoff:** the pipeline cannot do incremental "changed since last run" loads. NYC 311 records change after the day they were created (they get closed, for example), and re-running a day picks those changes up. The raw zone then holds whatever the API returned at load time.

**Terraform state** is local (`infra/terraform/terraform.tfstate`, gitignored). This is a one-person project; a team would use an S3 backend with locking.

## 2. Partitions

| Zone | Key | Why this key |
|---|---|---|
| Raw | `dt=D` | The load unit. One file per day, overwritten on every run. |
| Curated | `created_date=D` | The column analysts filter on. It equals the raw `dt`, so one raw day maps to exactly one curated partition. |
| Gold | `created_date=D` per table | Same key everywhere, so one day can be rebuilt across every table |
| Published | `created_date=D` | One marker per day; consumers check one path |

**The day is a New York calendar day.** The API's `created_date` is New York local time without a zone. The ingest query uses `D 00:00 ≤ created_date < D+1 00:00` in that local time. Spark parses it the same way: the Spark session sets `spark.sql.session.timeZone=America/New_York` (`build_spark` in `spark/transform.py`), so each row's `created_date` matches its raw `dt`. Parquet stores the timestamp as an instant (UTC); readers that show UTC see 05:00 for New York midnight in winter.

**Overwrite, not append.** The raw file is replaced. Spark writes with `partitionOverwriteMode=dynamic`, which replaces only the partitions in the job's output and leaves every other day untouched. This makes re-runs idempotent: Phase 7 showed byte-identical raw and row-identical tables after a re-run.

**Small partitions.** A day is about 7,000–12,500 rows (a few MB). That is small for Parquet, but the day is the unit of reprocessing and of quality checks. Compaction into monthly files would make one-day reruns rewrite a month.

## 3. Backfill

| Choice | Alternative | Why |
|---|---|---|
| Scheduler-managed backfill (`POST /backfills`) of `nyc311_ingest` only | CLI backfill, clearing runs, a "backfill" DAG | The scheduler applies the same pools, retries and timeouts as scheduled runs. Transform and quality follow through assets, so they need no separate backfill. |
| Dates come from the asset event, not the downstream run's own date | Downstream DAGs derive the date from their logical date | An asset-triggered run's logical date is "when the event arrived". Backfilling 2024 would otherwise process today. |
| `max_active_runs=2` for the backfill, `socrata_pool` 2 slots | More | Keeps the API load modest. The 31 downloads took about 3 minutes, so more parallelism would gain little. |
| `emr_pool` 1 slot, counting deferred tasks | Parallel EMR jobs | Each job rewrites `daily_volume_trend` for D…D+6. Two jobs running at once could overwrite each other's trend rows with ones computed from incomplete data. A deferred wait must count, or the pool would let a second job start while the first is still running. |
| `nyc311_transform` `max_active_runs=32` | 1 | With 1, asset events arriving during a run wait as pending and later runs see them merged. 32 runs at once is safe because the pool still serialises EMR. |
| `reprocess_behavior=completed` | `none` / `failed` | A rerun of a successful day must actually run, to prove idempotency. |
| One EMR job per date | Many dates per job | Retries and failure alerts stay per day. Cost: a year would take about 15 hours. |

**The 7-day trend across a backfill.** `daily_volume_trend` for D uses D-6…D. When D is backfilled, the trend for D+1…D+6 also changes, so each job reads curated D-6…D+6 and rewrites the trend for D…D+6. With jobs running one at a time, in any order, the last write for each day sees every day that exists. A day at the start of the data (2024-01-01) has fewer than 7 days in its window; `days_in_window` says how many.

**Backfill over an existing scheduled day.** A backfill date that already has a scheduled run reruns that run in place (same run id) instead of creating a new one. Phase 7 used this to compare scheduled and backfilled output for 2026-12-26.

## 4. Data quality

### Where checks happen

| Layer | Check | Action on failure |
|---|---|---|
| Ingest (`dags/common/validation.py`) | Records downloaded = the API's `count(*)` for the day (and not 0); every record has a `unique_key` and a `created_date` inside day D; no duplicate `unique_key` | Task fails (retries), no raw file, no `raw_311` event |
| Spark | Required fields present; timestamps and coordinates parse; no two different rows share a `unique_key` | Bad values are set to null and flagged. A conflicting duplicate fails the job. |
| Quality DAG | 7 checks after each day is built | No `_READY.json`; `NYC311_ALERT` in CloudWatch |

### The quality gate (`dags/common/quality.py`)

`partitions_exist` runs first; if it fails, the other checks are skipped.

| Check | Rule |
|---|---|
| `row_count_in_bounds` | 3,000 ≤ curated rows ≤ 20,000 (from `nyc311_config`) |
| `no_rows_lost` | Every raw `unique_key` is in curated |
| `no_null_keys` | No null `unique_key` or `created_timestamp` |
| `no_duplicate_keys` | `unique_key` is unique |
| `rows_on_partition_day` | Every `created_timestamp` is within day D in New York |
| `gold_totals_match_curated` | Totals of `complaints_by_type`, `_by_agency`, `_by_borough`, `status_mix` and `daily_volume_trend` equal the curated row count |
| `known_boroughs` | Every borough is one of the five, or UNSPECIFIED |

Flagged rows (bad closed date, bad coordinates, negative resolution time, closed without a closed date) are counted and reported but do not fail the gate. They are real data problems in the source, kept for analysts.

### Why these choices

| Choice | Alternative | Why |
|---|---|---|
| Checks in an Airflow DAG with pyarrow | A Spark step on EMR, Great Expectations, Deequ | A day is about 10 MB, which fits in a worker. No new service, and a failed check is a visible failed task. |
| Fixed row limits (3,000–20,000) | Limits from history (for example ±3 standard deviations) | Simple and explainable. January 2024 ran 6,707–12,559. Data-based limits need history the first runs don't have. |
| A ready marker per day | Write gold to a "staging" path and move it | S3 has no atomic rename. A marker is one small write, and consumers check one path. |
| Delete the marker before checking | Leave the old one | A re-run that fails must not leave yesterday's "ready" behind. |
| A failed check fails at once, without retries (`AirflowFailException`) | Retry like other errors | Bad data will not fix itself; retries only delay the alert. Errors such as S3 timeouts still retry. |

## 5. Reliability

| Risk | Handling |
|---|---|
| API rate limit or outage | Per-request retry on 429/5xx (5 tries, backoff up to 120 s, honours `Retry-After`), then 3 task retries with exponential backoff |
| API not yet published the day | `wait_for_source_publish` sensor, reschedule mode (frees the worker), checks every 30 min for up to 48 h |
| A hung download | `execution_timeout` 30 min on ingest |
| A hung or failed Spark job | EMR `executionTimeoutMinutes=60`. The operator wrapper (`dags/common/emr.py`) cancels the job and reports the real error; provider 9.34.0 hid it behind `KeyError('job_details')`. |
| Long EMR waits holding workers | Deferrable operator: the triggerer polls `GetJobRun` every 30 s |
| Silent failures | `on_failure_callback` logs `NYC311_ALERT …` to CloudWatch for every failed try |

## 6. What was left out and why

| Left out | Why |
|---|---|
| Streaming, CDC, Kafka | The source is a daily batch API; the assignment asks for batch |
| Delta Lake / Iceberg | Dynamic partition overwrite already gives idempotent day rewrites; no need for time travel or merges at this size |
| A catalog (Glue, Athena) | The dashboard reads Parquet directly; a catalog would add cost without being needed |
| Remote Terraform state | One-person assignment |
| Alerting to email or Slack | `NYC311_ALERT` lines in CloudWatch are enough for the assignment; a metric filter and SNS topic would be the next step |
