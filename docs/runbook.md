# CivicFlow — Runbook

Everyday operations on MWAA. Every command assumes:

```bash
export AWS_PROFILE=civicflow AWS_REGION=us-east-1
```

```bash
aws sso login --profile civicflow
```

## Is a day ready?

A day D is ready to use only when its marker exists:

```bash
aws s3 ls s3://$(terraform -chdir=infra/terraform output -raw data_bucket_name)/nyc311/published/created_date=2024-01-10/
```

No `_READY.json` means the day is not loaded yet, failed a check, or was loaded before the quality gate existed.

## Deploy a change

| Changed | Command | Takes effect |
|---|---|---|
| `dags/` | `scripts/deploy_dags.sh` | About 1 minute |
| `spark/` | `scripts/deploy_spark.sh` | Next EMR job |
| Variables, pools, the token | `SOCRATA_APP_TOKEN=... uv run python scripts/mwaa_bootstrap.py` | Immediately |
| `mwaa/requirements.txt` or `infra/terraform/` | `terraform -chdir=infra/terraform plan`, review, then `apply` | A requirements update takes about 20 min |

## Backfill a range

1. Start a scheduler-managed backfill of `nyc311_ingest` (UI: **nyc311_ingest → Trigger → Backfill**), from D1 to D2 in New York time, with **max active runs 2** and **reprocess behavior: completed**.
2. Do not backfill `nyc311_transform` or `nyc311_quality`; they follow through the assets.
3. Expect about 2.5 minutes per day, because EMR jobs run one at a time.
4. When it is done, check that every day has a `_READY.json`.

## Re-run the quality gate without reloading

Use this for days that were built before the gate existed, or after a quality fix:

1. **nyc311_quality → Trigger** with the `dates` parameter set, for example `["2024-01-01","2024-01-02"]`.
2. Each date gets its own mapped `check_and_publish` group.

## When something fails

Search the task logs for the alert line:

```bash
aws logs filter-log-events --log-group-name airflow-civicflow-Task --filter-pattern NYC311_ALERT --max-items 20
```

| Failed task | Likely cause | What to do |
|---|---|---|
| `wait_for_source_publish` (timed out after 48 h) | The API has not published the day | Check the dataset on NYC Open Data; backfill the day later |
| `ingest` | API 429/5xx after all retries, or a record-count mismatch | Retry the task. A count mismatch usually means the API changed during paging; a retry reads it again. |
| `run_spark` | EMR job failed; the alert names the job ID and EMR's error | Read the driver log under `nyc311/logs/applications/<app>/jobs/<job id>/`. Fix and `deploy_spark.sh`, then clear the task. |
| `run_quality_checks` | A check failed (no retries) | The task log lists each check with its detail. Fix the data or code, re-run the day (backfill), and the gate runs again. |
| `publish` | `upstream_failed` | Expected when the checks failed |

## Costs and teardown

| Resource | Billed |
|---|---|
| MWAA `mw1.micro` | Every hour it exists |
| NAT gateway | Every hour, plus data |
| EMR Serverless | Only while jobs run; it stops after 15 idle minutes |
| S3 | Storage, about 12 MB per day loaded (raw + curated + gold) |

To remove everything: the buckets are not `force_destroy`, so empty them first (this deletes all data and DAG history):

```bash
aws s3 rm s3://$(terraform -chdir=infra/terraform output -raw data_bucket_name) --recursive
```

The artifacts bucket is versioned, so delete its object versions in the S3 console (**Empty** button), then:

```bash
terraform -chdir=infra/terraform destroy
```
