# Phase 6 — EMR Serverless and MWAA Integration

**Project:** CivicFlow
**Status:** Completed
**AWS Region:** us-east-1

## 1. Implementation

The pipeline now runs on AWS end to end: Amazon MWAA (Airflow 3.3.1) orchestrates, EMR Serverless (Spark 4.0.2) transforms, S3 stores every layer.

```
nyc311_ingest ──raw_311──► nyc311_transform ──daily_311_metrics──► (Phase 8 quality DAG)
  wait_for_source_publish      resolve_dates
  ingest (socrata_pool)        build_jobs
                               run_spark  (EMR, mapped per date, emr_pool, deferrable)
                               publish_metrics
```

### Infrastructure (Terraform)

| Resource | File | Configuration |
|---|---|---|
| EMR Serverless application | `emr_serverless.tf` | `emr-spark-8.0.0` (Spark 4.0.2), ARM64, auto-start, auto-stop after 15 idle min, no pre-initialized capacity, ceiling 8 vCPU / 32 GB, job logs to `nyc311/logs/` |
| NAT gateway + Elastic IP | `nat.tf` | One NAT in public subnet 1; default route from both private route tables |
| MWAA environment | `mwaa.tf` | `civicflow`, Airflow 3.3.1, `mw1.micro`, 1 worker, private subnets, public UI (IAM sign-in), logs to CloudWatch |
| `requirements.txt` object | `mwaa.tf` | Uploaded and version-pinned by Terraform |
| EMR job role policy | `iam.tf` | Read `spark/*` in the artifacts bucket; write `nyc311/logs/*`; read raw; write curated and gold |
| Outputs | `outputs.tf` | EMR app ID, EMR role ARN, MWAA name and UI host |

### Spark job (`spark/transform.py`)

- Added a runnable entry point: `--dates`, `--raw`, `--curated`, `--gold`.
- Session time zone `America/New_York`; dynamic partition overwrite.
- Fails on a date with zero raw rows.
- Recomputes the 7-day rolling trend for D..D+6 from Silver D-6..D+6, so results do not depend on processing order.
- `aggregate.py`: open statuses include ASSIGNED and STARTED; average resolution hours rounded to 2 decimals.

### Ingestion (`dags/nyc311_ingest.py`, `dags/common/`)

- New first task `wait_for_source_publish`: a reschedule-mode sensor that waits until the API holds records created after the day ended (checks every 30 min, up to 48 h).
- Zero-record guard: a day with 0 records fails instead of writing an empty partition.
- Reads config from JSON Variables and the token from the connection's header extra.

### Transformation DAG (`dags/nyc311_transform.py`)

| Task | Behaviour |
|---|---|
| `resolve_dates` | Dates from the triggering `raw_311` events (or a manual `dates` param); deduplicated, sorted |
| `build_jobs` | One EMR request per date from the `nyc311_emr` / `nyc311_config` Variables |
| `run_spark` | `EmrServerlessStartJobOperator`, mapped per date, `deferrable=True`, `emr_pool` (1 slot), one at a time, 2 retries, 1 h limit; job run ID in XCom |
| `publish_metrics` | Emits `daily_311_metrics` with the dates and EMR job run IDs |

DAG settings: `schedule=[raw_311]`, `max_active_runs=1`, failure callback on every task.

### Configuration

| Item | Location |
|---|---|
| Variables | `nyc311_config` (bucket, SODA base URL, dataset ID, page size, timeout), `nyc311_emr` (app ID, role ARN, script, py-files, Spark settings, backfill setting); example in `mwaa/variables.example.json` |
| Connections | `nyc311_soda` (HTTP, token in `extra.headers.X-App-Token`), `aws_default` (execution role on MWAA); documented in `mwaa/connections.md` |
| Pools | `socrata_pool` (2), `emr_pool` (1) |

### Scripts

| Script | Purpose |
|---|---|
| `scripts/deploy_spark.sh` | Zip `aggregate.py`, upload it and `transform.py` to `s3://<artifacts>/spark/` |
| `scripts/deploy_dags.sh` | Sync the pipeline DAGs and `common/` to `s3://<artifacts>/dags/` |
| `scripts/mwaa_bootstrap.py` | Create Variables, pools and Connections on MWAA through the Airflow REST API (`InvokeRestApi`); values from `terraform output`, token from `SOCRATA_APP_TOKEN` |

## 2. Engineering Challenges and Bottlenecks

### CH-01 — Incomplete days at midnight

The city publishes with a delay of about a day. A midnight run fetched partial days, and on some days zero records. **Fix:** a readiness sensor (newest `created_date` must be past the end of the day) plus a zero-record guard.

### CH-02 — Rolling average depended on processing order

The 7-day window of day D depends on D-6..D. Backfilling out of order left later days with averages computed before their earlier days existed. **Fix:** each job rewrites the trend for D..D+6, and transform jobs run one at a time. Verified: 12 synthetic days processed in order, shuffled, and as one batch produced identical gold.

### CH-03 — Several dates in one asset-triggered run

While a transform run is busy, further `raw_311` events queue up and the next run receives all of them. **Fix:** `resolve_dates` reads every event, and `run_spark` maps over the dates.

### CH-04 — Floating-point drift between engines

EMR and local runs produced averages differing by about 1e-12 hours (summation order). That breaks exact "backfill equals scheduled run" comparisons. **Fix:** round averages to 2 decimals; reruns now match exactly.

### CH-05 — EMR executor defaults

The first job was rejected: EMR starts 3 executors by default, more than the cap of 2. **Fix:** `spark.dynamicAllocation.initialExecutors=1`. Rejected before compute, so nothing was billed.

### CH-06 — Backfill runs never started on MWAA

The backfill run stayed queued because `nyc311_ingest` was paused: the scheduler does not start runs of a paused DAG, backfills included. **Fix:** unpause the DAG before backfilling.

### CH-07 — Developer permissions discovered during apply

The SSO developer role lacked EMR Serverless, MWAA and `ec2:DescribeAddressesAttribute`. Each was added to the permission set. A partial apply left a tainted Elastic IP, which was untainted rather than replaced.

## 3. Engineering Decisions and Tradeoffs

| Decision | Alternative | Reason |
|---|---|---|
| One EMR job per date | One job for many dates | Simple to retry and observe; the cold start (~85 s) costs time, not much money |
| Rolling-trend recompute D..D+6 | Recompute the full history | Bounded work per job; order-independent results |
| Serialized transforms (`max_active_runs=1`, `emr_pool` 1 slot) | Parallel jobs | Two jobs could rewrite the same trend dates concurrently |
| No pre-initialized EMR capacity | Warm workers | Warm capacity bills while idle; jobs are short |
| ARM64 workers | x86 | Lower price per vCPU-hour |
| Small Spark sizing (2 vCPU / 4 GB, ≤ 2 executors) | Assignment example (4 vCPU / 8 GB) | One day is ~10 MB; Spark work takes ~45 s |
| Script in the artifacts (code) bucket | Data bucket `nyc311/scripts/` (assignment example) | Matches the Phase 2 split of code and data; the path is a Variable either way |
| `mw1.micro` | `mw1.small` | Cheapest class; 3 task slots suffice because the EMR wait is deferred |
| One NAT gateway | One per AZ | Halves NAT cost; an AZ outage only matters in production |
| JSON Variables | Flat Variables | Fewer lookups; allowed by §6.1 |
| Backfill `max_active_runs` passed at backfill creation | DAG-level Variable | A DAG argument would need a parse-time Variable read |
| Bootstrap through `InvokeRestApi` | Manual UI entry or Secrets Manager | Reproducible, no extra infrastructure, no secrets in the repo |
| Log-based failure alert | SNS email | No extra resources; searchable in CloudWatch |

## 4. Validation Results

| Check | Environment | Result |
|---|---|---|
| Readiness check vs live API | Local | 2024-01-01 ready, 2026-12-24 ready, 2026-12-25 not ready (newest record 03:01 that day) |
| Zero-record guard | Local, fake API | Raised; nothing uploaded |
| Order independence (12 synthetic days) | Local Spark | In order, shuffled and batch runs: all 8 gold tables identical; averages match hand calculation |
| Standalone EMR run, 2024-01-01 | EMR | SUCCESS; 7,269 raw = 7,269 curated rows |
| EMR vs local output, same raw file | EMR + local | All 8 gold tables identical (after rounding) |
| Rerun of 2024-01-01 | EMR | Still 7,269 curated rows: overwrite, no duplicates |
| Local Airflow end to end, 2024-01-02 | Local Docker Airflow + EMR | Backfill → `raw_311` → transform → EMR → `daily_311_metrics`; wait ran in the triggerer |
| MWAA end to end, 2024-01-03 | MWAA + EMR | Backfill → `raw_311` (9,534 records) → asset-triggered transform → `run_spark` deferred → EMR job SUCCESS → `daily_311_metrics` with the job run ID |
| Rolling trend after 3 days | S3 gold | 7,269.0 → 8,394.5 → 8,774.33 (3 days in window): matches hand calculation |
| DAG parsing | Local + MWAA | No import errors; no Variable or Connection reads at parse time |
| Terraform drift | — | `No changes` after every apply |

### EMR job measurements (one day)

| Measure | Value |
|---|---|
| Submit → running (cold start) | ~85 s |
| Spark execution | 45 s |
| Total | ~2 min |
| Billed | 0.067 vCPU-h, 0.167 GB-h per job |

### Cost while running

| Item | Rate |
|---|---|
| MWAA `mw1.micro` | ~$0.29/h (third-party figure; AWS lists $0.49/h for small) |
| NAT gateway | ~$0.045/h + data |
| EMR Serverless | Under $0.01 per daily job (estimate) |

## 5. Known Limitations and Next Steps

- CloudWatch task logs and the `NYC311_ALERT` line were not verified: the developer role cannot read CloudWatch Logs.
- The failure alert writes a log line only; there is no email or chat notification.
- `aws_default` on MWAA relies on the execution role; the empty connection only sets the region.
- The MWAA UI is public (IAM-authenticated), not private.
- One NAT gateway is a single point of failure for outbound traffic.
- Medians and P90 are unrounded; they already match exactly between runs.
- Pausing a DAG blocks its backfills; the runbook must unpause first.
- Next: Phase 7, a scheduler-managed backfill of January 2024 with throttling, plus the scheduled-vs-backfill proof.

## 6. Interview Preparation

### Orchestration

1. Why do the DAGs chain through Assets instead of a sensor or a time offset?
2. How does an asset-triggered run receive more than one `raw_311` event, and how does the DAG handle it?
3. Why is `{{ ds }}` wrong in an asset-triggered DAG?
4. What does `deferrable=True` change for the EMR operator, and which component does the waiting?
5. Why use dynamic task mapping with `max_active_tis_per_dagrun=1` instead of one task per date?
6. What do `max_active_runs`, pools and `max_active_tis_per_dagrun` each limit?
7. Why can't a Variable set a DAG's `max_active_runs`?
8. Why does a paused DAG block its backfill runs?
9. How does the readiness sensor decide a day is complete, and why reschedule mode?
10. What happens when the EMR task is retried after a failed job?

### Spark and data correctness

11. Why does processing order change a rolling 7-day average, and how does the D..D+6 recompute fix it?
12. Why do transform jobs need to run one at a time?
13. How does dynamic partition overwrite make reruns idempotent?
14. Why did EMR and local averages differ in the 12th decimal?
15. Why is the Spark session time zone set to New York, and what changes if it is UTC?
16. Why fail a job on zero raw rows instead of writing nothing?
17. How was "backfill equals scheduled run" verified before the real backfill?

### EMR Serverless

18. What is the difference between maximum capacity and what you are billed for?
19. Where does the ~85 s cold start come from, and what would remove it?
20. Why did the first job fail with `initialExecutors`, and why was it free?
21. How does `--py-files` ship `aggregate.py`, and why a zip?
22. Which permissions does the EMR job role need, and which does MWAA need to submit jobs?

### MWAA and AWS

23. Why does MWAA need a NAT gateway here?
24. Why `mw1.micro`, and what limits does it impose?
25. How does MWAA load DAGs and requirements, and why is the requirements object version pinned?
26. How are Variables and Connections created on MWAA without the UI?
27. How does `aws_default` get credentials on MWAA?
28. What is `iam:PassRole`, and why do both the developer and the MWAA role need it?
29. What would you change to run this in production?
30. How would you cut the environment's idle cost?

## Change Log

| What | Why |
|---|---|
| `dags/common/socrata.py`: `fetch_latest_created_date` | Readiness check needs the newest published record |
| `dags/common/ingestion.py`: `source_has_published`, zero-record guard | Stop saving incomplete or empty days |
| `dags/common/config.py` (new) | One place for Variables, the token, S3 paths, assets and date resolution |
| `dags/common/alerts.py` (new) | Failure alert path required by §8 |
| `dags/nyc311_ingest.py`: sensor, JSON Variables, header token, shared asset | Readiness, §6.1/§6.2 config rules |
| `dags/nyc311_transform.py` (new content) | Part B: asset-triggered EMR transformation |
| `spark/transform.py`: entry point, NY time zone, rolling recompute | Runnable on EMR; order-independent trend |
| `spark/aggregate.py`: ASSIGNED/STARTED as open; rounded averages | Correct status mix; exact reruns |
| `infra/terraform/emr_serverless.tf` (new) | EMR Serverless application |
| `infra/terraform/iam.tf`: EMR log writes, script location | Job logs; code stays in the artifacts bucket |
| `infra/terraform/nat.tf` (new) | Outbound internet for MWAA |
| `infra/terraform/mwaa.tf` (new) | MWAA environment and requirements |
| `infra/terraform/outputs.tf` | IDs for scripts and Variables |
| `mwaa/requirements.txt` | Constraint file for Airflow 3.3.1 |
| `mwaa/variables.example.json`, `mwaa/connections.md` | Documented config, no secrets |
| `scripts/` (new) | Reproducible deploys and MWAA bootstrap |
| Phase 7 update: transform `max_active_runs` is now 32 and `emr_pool` counts deferred tasks | `max_active_runs=1` held asset events back during the January backfill; see `reports/phase-07-backfill.md` |
