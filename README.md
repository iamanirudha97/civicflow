# CivicFlow — NYC 311 batch pipeline on AWS

CivicFlow loads one day of NYC 311 service requests at a time from the City's open data API. It cleans the data with Spark and publishes daily metrics tables that have passed a quality check. Airflow on Amazon MWAA runs it, Spark runs on EMR Serverless, the data lives in S3, and Terraform builds the infrastructure.

![Architecture](docs/architecture.png)

**Contents:** [Overview](#1-overview) · [AWS setup](#2-aws-setup) · [Airflow configuration](#3-airflow-configuration) · [How to run](#4-how-to-run) · [Transformations](#5-transformations) · [Backfill proof](#6-backfill-proof) · [Dashboard](#7-dashboard) · [Repository map](#8-repository-map)

---

## 1. Overview

| Step | Where | What happens |
|---|---|---|
| Ingest | `nyc311_ingest` (MWAA) | Every day at 00:00 New York time, it waits until the API has published the previous day, then downloads that day page by page and writes `raw/dt=D/records.json`. It then emits the `raw_311` asset. |
| Transform | `nyc311_transform` (MWAA → EMR Serverless) | Triggered by `raw_311`. It submits one Spark job per date and waits without holding a worker. The job writes `curated/` and 8 `gold/` tables, then the DAG emits `daily_311_metrics`. |
| Quality gate | `nyc311_quality` (MWAA) | Triggered by `daily_311_metrics`. It runs 7 checks per date. If they pass it writes `published/created_date=D/_READY.json`; if they fail it raises an alert and writes no marker. |
| Dashboard | `scripts/build_dashboard.py` (local) | Reads gold from S3 and writes the static page in `docs/dashboard/`. |

**Source:** NYC Open Data, *311 Service Requests from 2010 to Present* (`erm2-nwe9`), through the Socrata SODA API.

**Day boundary:** a "day" `D` is a calendar day in New York (`America/New_York`). The ingest query asks for `created_date` from `D 00:00` up to, but not including, `D+1 00:00`, in the API's local time.

**Versions:**

| Component | Version |
|---|---|
| Airflow | 3.3.1 (MWAA) |
| Python | 3.12 |
| Spark | 4.0.2 (EMR release `emr-spark-8.0.0`) |
| Terraform | >= 1.5, AWS provider ~> 6.0 |
| Python packaging | uv |

## 2. AWS setup

Everything below is in `infra/terraform/`. The region is **us-east-1**. The account ID is written as `<acct>`.

| Resource | Name / setting | Terraform file |
|---|---|---|
| MWAA environment | `civicflow`, Airflow 3.3.1, `mw1.micro`, public web UI, workers in private subnets | `mwaa.tf` |
| EMR Serverless app | `civicflow-spark`, `emr-spark-8.0.0`, ARM64, auto-start, auto-stop after 15 min idle, max 8 vCPU / 32 GB | `emr_serverless.tf` |
| Data bucket | `civicflow-data-<acct>`: the data lake, public access blocked | `s3.tf` |
| Artifacts bucket | `civicflow-artifacts-<acct>`: DAGs, `requirements.txt`, Spark code; versioned (required by MWAA) | `s3.tf`, `mwaa.tf` |
| Network | VPC `10.0.0.0/16`, 2 public and 2 private subnets, 1 NAT gateway, MWAA security group | `vpc.tf`, `networking.tf`, `nat.tf`, `security_groups.tf` |
| IAM | `civicflow-mwaa-execution-role`, `civicflow-emr-execution-role` | `iam.tf` |

### S3 layout (data bucket, prefix `nyc311/`)

| Zone | Path | Format | Partition | Written by |
|---|---|---|---|---|
| Raw | `raw/dt=D/records.json` | NDJSON, one API record per line | `dt` = New York day | `nyc311_ingest` |
| Curated | `curated/created_date=D/` | Parquet | `created_date` | EMR job |
| Gold | `gold/<table>/created_date=D/` | Parquet (8 tables) | `created_date` | EMR job |
| Published | `published/created_date=D/_READY.json` | JSON marker | `created_date` | `nyc311_quality` |
| Logs | `logs/` | EMR driver and executor logs | job | EMR job |

Each write replaces only its own day: the raw file is overwritten, and Spark uses dynamic partition overwrite. Running a day again therefore replaces it rather than adding to it.

### IAM roles (summary; details in [`infra/iam.md`](infra/iam.md))

| Role | Assumed by | Can do |
|---|---|---|
| `civicflow-mwaa-execution-role` | MWAA | Read the artifacts bucket. Read/write `raw/*`. Read `curated/*` and `gold/*`. Read/write/delete `published/*`. Start, get and cancel EMR Serverless jobs. Pass the EMR role to EMR Serverless only. Write CloudWatch logs and metrics; use the MWAA SQS queue. |
| `civicflow-emr-execution-role` | EMR Serverless jobs | Read `spark/*` in the artifacts bucket. Read `raw/*`. Write `curated/*`, `gold/*` and `logs/*`. |

### Build it

```bash
aws sso login --profile civicflow
```

```bash
terraform -chdir=infra/terraform init
```

```bash
terraform -chdir=infra/terraform plan -out tfplan
```

```bash
terraform -chdir=infra/terraform apply tfplan
```

Creating MWAA takes about 30 minutes. Terraform state stays local (`terraform.tfstate`, gitignored).

**Cost:** MWAA and the NAT gateway are billed by the hour whether or not jobs run. EMR Serverless is billed only while jobs run: the 66 Phase 7 jobs used 4.42 vCPU-hours and 11.03 GB-hours. Teardown steps are in the [runbook](docs/runbook.md#costs-and-teardown).

## 3. Airflow configuration

### Variables

There are two JSON Variables; the template is [`mwaa/variables.example.json`](mwaa/variables.example.json).

| Variable | Keys | Used by |
|---|---|---|
| `nyc311_config` | `bucket`, `soda_base`, `dataset_id`, `page_size` (2000), `request_timeout` (60 s), `quality_min_rows` (3000), `quality_max_rows` (20000) | all three DAGs |
| `nyc311_emr` | `application_id`, `job_role_arn`, `spark_script`, `py_files`, `spark_submit_parameters`, `backfill_max_active_runs` (2, a recorded setting only) | `nyc311_transform` |

DAG files read Variables only inside tasks, never at parse time.

### Connections and pools

| Name | Type | Purpose |
|---|---|---|
| `nyc311_soda` | HTTP | Host `https://data.cityofnewyork.us`; the app token sits in `extra` as `{"headers": {"X-App-Token": "..."}}` |
| `aws_default` | AWS | Empty on MWAA, so boto3 uses the execution role |
| `socrata_pool` | Pool, 2 slots | At most 2 API downloads at once |
| `emr_pool` | Pool, 1 slot, deferred tasks counted | One EMR job at a time, including while it waits |

**How the token is supplied:** the token is never in the repo or in a Variable. `scripts/mwaa_bootstrap.py` reads it from the `SOCRATA_APP_TOKEN` environment variable on your machine and writes it into the `nyc311_soda` connection through the MWAA REST API. The DAG sends it as the `X-App-Token` header. See [`mwaa/connections.md`](mwaa/connections.md).

### Assets chaining

| Asset | Producer | Consumer | Event extra |
|---|---|---|---|
| `raw_311` | `nyc311_ingest.ingest` | `nyc311_transform` | `{"partition_date": D, "record_count": n}` |
| `daily_311_metrics` | `nyc311_transform.publish_metrics` | `nyc311_quality` | `{"partition_dates": [D, ...], "emr_job_run_ids": [...]}` |

Both are declared in `dags/common/config.py`.

Downstream DAGs take their dates from the event extra, not from their own run time. A backfill of January 2024 therefore transforms January 2024, not "today".

### DAG settings

| DAG | Schedule | Key settings |
|---|---|---|
| `nyc311_ingest` | `CronDataIntervalTimetable("0 0 * * *", America/New_York)`, `catchup=False`, `max_active_runs=1` | The run for interval [D, D+1) loads day D. Sensor `wait_for_source_publish` (reschedule mode, every 30 min, up to 48 h). `ingest` uses `socrata_pool`, 3 retries with exponential backoff, 30 min time limit. Per-request retry on 429/5xx (5 tries, honours `Retry-After`). |
| `nyc311_transform` | `[raw_311]` | `max_active_runs=32`. `run_spark` is mapped per date, deferrable, in `emr_pool`, 2 retries; EMR job limit 60 min. On failure it cancels the EMR job and reports the real error. |
| `nyc311_quality` | `[daily_311_metrics]` | Mapped per date: `run_quality_checks` (2 retries, 15 min limit; a failed check fails at once, without retries), then `publish`. |

Failures in any task log an `NYC311_ALERT` line to CloudWatch (`dags/common/alerts.py`).

## 4. How to run

### Deploy

```bash
export AWS_PROFILE=civicflow
```

```bash
scripts/deploy_spark.sh
```

```bash
scripts/deploy_dags.sh
```

```bash
SOCRATA_APP_TOKEN=... uv run python scripts/mwaa_bootstrap.py
```

`deploy_spark.sh` uploads `spark/transform.py` and `spark/aggregate.zip`. `deploy_dags.sh` syncs `dags/` (the `test_*` learning DAGs are left out). The bootstrap creates or updates the Variables, the pools and the `nyc311_soda` connection. New DAGs start paused, so unpause the three `nyc311_*` DAGs in the MWAA UI.

### A normal run

Nothing to do once the DAGs are unpaused. Each night at 00:00 New York time, `nyc311_ingest` runs for the previous day. When the API has that day, the chain runs ingest → transform → quality. A day is ready to use when `published/created_date=D/_READY.json` exists.

To redo one day, run a one-day backfill (below) with `from_date` = `to_date` = D.

### A backfill (January 2024)

Start a scheduler-managed backfill of `nyc311_ingest` only; transform and quality follow through the assets.

| Setting | Value | Why |
|---|---|---|
| Range | `from_date` 2024-01-01T00:00 → `to_date` 2024-01-31T00:00, New York time (both ends included) | The logical date is the start of the data interval, so this loads 2024-01-01 … 2024-01-31 |
| `max_active_runs` | 2 | At most 2 API downloads at once (matches `socrata_pool`) |
| `reprocess_behavior` | `completed` | Re-runs dates that already succeeded |
| EMR | `emr_pool` (1 slot) | One Spark job at a time; each job also rewrites the 7-day trend for the next 6 days |

In the UI: **DAGs → nyc311_ingest → Trigger → Backfill**. Or call the Airflow REST API through MWAA (`POST /api/v2/backfills`):

```json
{
  "dag_id": "nyc311_ingest",
  "from_date": "2024-01-01T00:00:00-05:00",
  "to_date": "2024-01-31T00:00:00-05:00",
  "max_active_runs": 2,
  "reprocess_behavior": "completed"
}
```

January 2024 took about 3 minutes to ingest and 159 minutes end to end, because EMR jobs run one at a time (median 129 s per job). The steps for the backfill, the quality gate and recovery are in the [runbook](docs/runbook.md).

## 5. Transformations

Code: `spark/transform.py` (raw → curated) and `spark/aggregate.py` (curated → gold). EMR runs `transform.py --dates D[,D...] --raw ... --curated ... --gold ...`.

### Curated (silver) — `curated/created_date=D/`

| Step | Rule |
|---|---|
| Read | Fixed raw schema, `FAILFAST` |
| Required fields | Drop rows with no `unique_key` or `created_date` |
| Timestamps | `try_to_timestamp`. A bad `closed_date` becomes null and sets `invalid_closed_date`. |
| Coordinates | Cast to double. Out of range (±90 / ±180) becomes null and sets `invalid_latitude` / `invalid_longitude`. |
| Categories | Trim and upper-case `agency`, `borough`, `status`, `complaint_type`, `open_data_channel_type` |
| Duplicates | Drop exact duplicate rows. Two different rows with one `unique_key` fail the job. |
| Resolution | `resolution_hours` = closed − created, for closed requests only; flags `negative_resolution_time` and `closed_without_closed_date` |
| Partition | `created_timestamp` keeps the full time; `created_date` (date) is the partition |

Schema and sample rows: [`sample_output/`](sample_output/README.md).

### Gold — `gold/<table>/created_date=D/`

| Table | Grain | Measures |
|---|---|---|
| `complaints_by_type` | day × complaint type | `request_count` |
| `complaints_by_agency` | day × agency | `request_count` |
| `complaints_by_borough` | day × borough | `request_count` |
| `resolution_by_type` | day × complaint type (closed only) | `avg_resolution_hours`, `median_resolution_hours`, `p90_resolution_hours` |
| `resolution_by_agency` | day × agency (closed only) | `avg_resolution_hours`, `median_resolution_hours`, `p90_resolution_hours` |
| `status_mix` | day × borough | `total_requests`, `closed_requests`, `open_requests` (OPEN, IN PROGRESS, PENDING, ASSIGNED, STARTED), `unknown_requests` |
| `top_complaints_by_borough` | day × borough × rank (top 5) | `request_count`, `rank` |
| `daily_volume_trend` | day | `request_count`, `rolling_avg_7d`, `days_in_window` |

`daily_volume_trend` uses a window over the previous 6 days and the current day. To keep it correct, each job also rewrites the trend for the 6 days that follow `D`.

## 6. Backfill proof

Full details: [`reports/phase-07-backfill.md`](reports/phase-07-backfill.md). Scripts: `scripts/compare_partitions.py snapshot|compare`.

| Check | Result |
|---|---|
| January 2024 backfill | 31/31 ingest runs, 30/30 transform runs, 60 EMR tasks; no retries or failures |
| Raw vs curated | Equal every day; 287,253 rows; 0 duplicate `unique_key` |
| Rolling average | Recomputed by hand for 31 days: 31/31 match |
| Re-running a day (2024-01-03) | Re-backfilled alone, then again inside the full month: all 10 tables identical both times |
| Scheduled run vs backfill (2026-12-26) | Scheduled output snapshotted, then backfilled: raw byte-for-byte identical, all 10 tables row-for-row identical |
| Quality gate (Phase 8) | 32/32 real dates pass; 8/8 deliberately broken copies caught; all 31 January days have `_READY.json` (30 via one manual run of the gate) |

## 7. Dashboard

A static dashboard of January 2024 built from gold: open [`docs/dashboard/index.html`](docs/dashboard/index.html). Rebuild it:

```bash
AWS_PROFILE=civicflow uv run python scripts/build_dashboard.py --from 2024-01-01 --to 2024-01-31
```

![Daily requests](docs/dashboard/daily.png)

| | |
|---|---|
| ![Top complaint types](docs/dashboard/types.png) | ![Requests by borough](docs/dashboard/boroughs.png) |
| ![Status by borough](docs/dashboard/status.png) | ![Resolution by agency](docs/dashboard/resolution.png) |

## 8. Repository map

| Path | Contents |
|---|---|
| `dags/nyc311_ingest.py` | Ingest DAG: sensor, download, `raw_311` |
| `dags/nyc311_transform.py` | Transform DAG: EMR job per date, `daily_311_metrics` |
| `dags/nyc311_quality.py` | Quality DAG: checks and `_READY.json` |
| `dags/common/` | Shared code: `config` (Variables), `socrata` (API, retries), `ingestion`, `storage` (S3), `validation`, `quality` (checks), `emr` (operator fix), `alerts` |
| `dags/test_*.py` | Learning DAGs for local Airflow only (not deployed) |
| `spark/transform.py`, `spark/aggregate.py` | Spark job: curated and gold |
| `infra/terraform/` | All AWS infrastructure |
| `infra/emr_serverless.md`, `infra/iam.md` | EMR app and IAM details |
| `mwaa/` | `requirements.txt`, Variables template, Connections and pools |
| `scripts/` | Deploy, MWAA bootstrap, partition compare, dashboard and diagram builders |
| `docs/` | Architecture diagram, design decisions, runbook, dashboard |
| `sample_output/` | Curated and gold schemas with sample rows |
| `reports/` | One report per phase (1–10) |
| `docker-compose.yaml` | Local Airflow, used in phases 3–5 |
