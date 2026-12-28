# Airflow Connections

Create these out of band (Airflow UI, CLI or MWAA secrets). No secrets live in the repo.

## `nyc311_soda` (HTTP) — Socrata SODA API

| Field | Value |
|---|---|
| Connection type | HTTP |
| Host | `https://data.cityofnewyork.us` |
| Extra | `{"headers": {"X-App-Token": "<your app token>"}}` |

The ingestion DAG reads the token from `extra.headers.X-App-Token`. The request URL comes
from the `nyc311_config` Variable (`soda_base` + `dataset_id`).

```bash
airflow connections add nyc311_soda \
  --conn-type http \
  --conn-host https://data.cityofnewyork.us \
  --conn-extra '{"headers": {"X-App-Token": "<your app token>"}}'
```

## `aws_default` (AWS) — S3 and EMR Serverless

- **On MWAA:** leave login, password and extra empty. Boto falls back to the environment's
  execution role (`civicflow-mwaa-execution-role`).
- **Local Docker Airflow:** extra `{"profile_name": "civicflow", "region_name": "us-east-1"}`,
  using the SSO cache mounted by `docker-compose.yaml` (run `aws sso login --profile civicflow` first).

# Pools

| Pool | Slots | Include deferred | Used by | Why |
|---|---|---|---|---|
| `socrata_pool` | 2 | no | `nyc311_ingest.ingest` | At most 2 parallel API downloads, also during backfills |
| `emr_pool` | 1 | **yes** | `nyc311_transform.run_spark` | One EMR job at a time, including while it waits deferred; each job rewrites the rolling trend for the 6 following days |

```bash
airflow pools set socrata_pool 2 "Limits concurrent NYC 311 Socrata ingestion tasks"
airflow pools set emr_pool 1 "One EMR Serverless transform job at a time" --include-deferred
```

# Variables

Import `variables.example.json` after replacing the `<...>` placeholders
(values come from `terraform output`):

```bash
airflow variables import variables.json
```

`nyc311_emr.backfill_max_active_runs` is not read by any DAG: a DAG's `max_active_runs`
cannot come from a Variable without a parse-time read. It records the value to pass when
starting a scheduler-managed backfill of `nyc311_ingest` (UI "Max active runs", or the
backfill API's `max_active_runs`).

`nyc311_config.quality_min_rows` / `quality_max_rows` are the fixed row-count limits used by
`nyc311_quality` (3,000 and 20,000; January 2024 ranged from 6,707 to 12,559 rows a day).
