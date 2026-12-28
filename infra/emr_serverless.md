# EMR Serverless

Terraform: [`terraform/emr_serverless.tf`](terraform/emr_serverless.tf). Job submission: `dags/nyc311_transform.py`.

## Application

| Setting | Value | Why |
|---|---|---|
| Name | `civicflow-spark` | — |
| Release | `emr-spark-8.0.0` (Spark 4.0.2) | Same Spark version as local development |
| Architecture | ARM64 (Graviton) | Cheaper per vCPU-hour; the job is pure PySpark with no native libraries |
| Pre-initialised capacity | none | Workers start per job and are billed only while running |
| Auto-start | on | The first `StartJobRun` starts the application; no separate step in the DAG |
| Auto-stop | after 15 min idle | Stops between nightly runs and after a backfill |
| Maximum capacity | 8 vCPU, 32 GB across all jobs | A ceiling on the bill if a job is misconfigured |
| Scheduler | 15 concurrent runs, 6 h queue timeout (AWS defaults, declared to keep plans clean) | Airflow's `emr_pool` keeps it to 1 job in practice |
| Logs | `s3://civicflow-data-<acct>/nyc311/logs/` | Driver and executor logs for every job |

The application ID is a Terraform output (`emr_application_id`) and goes into the `nyc311_emr` Variable.

## Job

| Item | Value |
|---|---|
| Entry point | `s3://civicflow-artifacts-<acct>/spark/transform.py` |
| Python files | `--py-files s3://civicflow-artifacts-<acct>/spark/aggregate.zip` |
| Arguments | `--dates D --raw s3://…/nyc311/raw/ --curated s3://…/nyc311/curated/ --gold s3://…/nyc311/gold/` |
| Execution role | `civicflow-emr-execution-role` |
| Job time limit | `executionTimeoutMinutes=60` (AWS default is 12 h) |
| Spark resources | driver 2 cores / 4 GB, executors 2 cores / 4 GB, 1 initial, up to 2 (dynamic allocation) |

One job processes one day: about 10,000 rows. The smallest EMR worker sizes are more than enough; the Phase 7 jobs took a median of 129 s from submit to finish, most of it start-up.

Upload the code after any change to `spark/`:

```bash
AWS_PROFILE=civicflow scripts/deploy_spark.sh
```

## How Airflow submits and waits

1. `build_jobs` builds one request per date from the `nyc311_emr` Variable.
2. `run_spark` (`EmrServerlessJobOperator`, mapped per date, `emr_pool`) calls `StartJobRun` and gets a job run ID.
3. The task **defers**: it gives up its worker slot, and the triggerer polls `GetJobRun` every 30 s, up to 120 times (1 hour).
4. On `SUCCESS` the task resumes and returns the job run ID (XCom); `publish_metrics` puts all IDs into the `daily_311_metrics` event.
5. On failure, timeout or cancel, the wrapper in `dags/common/emr.py` cancels the job (if still running) and fails the task with EMR's own error message. The task then retries up to 2 times, 5 minutes apart.

`emr_pool` has 1 slot and counts deferred tasks, so only one EMR job runs at a time, even while waiting. Each job also rewrites the 7-day trend for the 6 days after D, so parallel jobs could overwrite each other's results.

## Cost

| Measure (Phase 7, 66 jobs) | Value |
|---|---|
| Billed vCPU-hours | 4.42 |
| Billed GB-hours | 11.03 |
| Estimated cost | about $0.24 |

The application costs nothing while stopped.
