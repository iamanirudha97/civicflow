#!/usr/bin/env bash
# Upload the DAGs to the MWAA environment's bucket (artifacts bucket, dags/).
# MWAA picks up changes within about a minute.
#
# Learning DAGs (test_*.py) stay local: they read the old flat Variables.
#
# Usage: AWS_PROFILE=civicflow scripts/deploy_dags.sh
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BUCKET="$(terraform -chdir="$ROOT/infra/terraform" output -raw artifacts_bucket_name)"

aws s3 sync "$ROOT/dags/" "s3://$BUCKET/dags/" \
  --delete \
  --exclude "*" \
  --include "nyc311_*.py" \
  --include "common/*.py"

echo "DAGs deployed to s3://$BUCKET/dags/"
