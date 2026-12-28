# IAM

Terraform: [`terraform/iam.tf`](terraform/iam.tf). There are two roles, each limited to the S3 prefixes it needs. No IAM users or access keys are created; people use AWS SSO (`aws sso login --profile civicflow`).

## Roles

| Role | Trusted by | Used for |
|---|---|---|
| `civicflow-mwaa-execution-role` | `airflow.amazonaws.com`, `airflow-env.amazonaws.com` | Everything the Airflow scheduler, workers and triggerer do |
| `civicflow-emr-execution-role` | `emr-serverless.amazonaws.com` | Everything the Spark job does |

## `civicflow-mwaa-execution-role`

Policy `mwaa_runtime`:

| Sid | Actions | Resource | Why |
|---|---|---|---|
| `ReadDeploymentArtifacts` | `s3:GetObject*`, `s3:GetBucket*`, `s3:List*` | artifacts bucket | MWAA reads DAGs and `requirements.txt` |
| `ListDataBucket` | `s3:ListBucket`, `s3:GetBucketLocation` | data bucket | Check which partitions exist |
| `ManageRawData` | Get, Put, Delete | `nyc311/raw/*` | Ingest writes the raw file |
| `ReadProcessedData` | Get | `nyc311/curated/*`, `nyc311/gold/*` | Quality checks read the day's output |
| `PublishReadyMarkers` | Get, Put, Delete | `nyc311/published/*` | Quality removes and writes `_READY.json` |
| `CheckPublicAccessBlock` | `s3:GetAccountPublicAccessBlock` | `*` | Required by MWAA |
| `ManageMWAALogs` | Create log groups and streams, put and read log events, run Logs Insights queries | `airflow-civicflow-*` log groups | Task and component logs |
| `DescribeLogGroups` | `logs:DescribeLogGroups` | `*` | Required by MWAA |
| `PublishCloudWatchMetrics` | `cloudwatch:PutMetricData` | `*` | Airflow metrics |
| `PublishAirflowMetrics` | `airflow:PublishMetrics` | environment `civicflow` | Required by MWAA |
| `ManageCeleryQueue` | SQS send, receive, delete, change visibility, get attributes and URL | `airflow-celery-*` queues | MWAA's Celery task queue |
| `AllowSQSEncryption` | KMS decrypt, encrypt, describe, generate data key | keys outside this account, only through SQS in us-east-1 | MWAA's AWS-owned queue key |

Policy `mwaa_emr`:

| Sid | Actions | Resource | Why |
|---|---|---|---|
| `ManageEMRServerlessJobs` | `StartJobRun`, `GetJobRun`, `CancelJobRun`, `GetApplication`, `StartApplication` | EMR Serverless applications in this account | Submit, watch and cancel Spark jobs |
| `PassEMRExecutionRole` | `iam:PassRole` | `civicflow-emr-execution-role` only, and only to `emr-serverless.amazonaws.com` | Jobs run as the EMR role, not as MWAA |

MWAA **cannot** write to `curated/` or `gold/`. Only Spark builds those.

## `civicflow-emr-execution-role`

Policy `emr_runtime`:

| Sid | Actions | Resource | Why |
|---|---|---|---|
| `ListBuckets` | List bucket, get location | data and artifacts buckets | Spark lists paths before reading |
| `ReadSparkScripts` | Get | `spark/*` in the artifacts bucket | `transform.py` and `aggregate.zip` |
| `WriteJobLogs` | Put, Get | `nyc311/logs/*` | Driver and executor logs |
| `ReadRawData` | Get | `nyc311/raw/*` | Input |
| `ManageProcessedData` | Get, Put, Delete, abort multipart upload, list upload parts | `nyc311/curated/*`, `nyc311/gold/*` | Output; dynamic overwrite deletes the old files of a day |
| `ListMultipartUploads` | `s3:ListBucketMultipartUploads` | data bucket | Clean-up of failed Parquet writes |

Spark **cannot** write raw data, read DAGs or write markers.

## Secrets

| Secret | Where it lives |
|---|---|
| Socrata app token | Airflow connection `nyc311_soda` (`extra.headers.X-App-Token`), written by `scripts/mwaa_bootstrap.py` from the local `SOCRATA_APP_TOKEN` environment variable. Never in the repo, Variables or logs. |
| AWS credentials | None stored. MWAA and EMR use their roles; people use SSO. |
