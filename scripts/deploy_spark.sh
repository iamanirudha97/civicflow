#!/usr/bin/env bash
# Package the Spark job and upload it to the artifacts (code) bucket.
#
#   spark/transform.py  -> s3://<artifacts>/spark/transform.py   (EMR entry point)
#   spark/aggregate.py  -> s3://<artifacts>/spark/aggregate.zip  (passed via --py-files)
#
# Usage: AWS_PROFILE=civicflow scripts/deploy_spark.sh
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BUILD="$ROOT/dist/spark"

BUCKET="$(terraform -chdir="$ROOT/infra/terraform" output -raw artifacts_bucket_name)"
DEST="s3://$BUCKET/spark"

rm -rf "$BUILD"
mkdir -p "$BUILD"

# --py-files takes a zip; aggregate.py must sit at the zip root so
# "from aggregate import ..." works on the EMR workers.
(cd "$ROOT/spark" && zip -q -X "$BUILD/aggregate.zip" aggregate.py)
cp "$ROOT/spark/transform.py" "$BUILD/transform.py"

aws s3 cp "$BUILD/transform.py" "$DEST/transform.py"
aws s3 cp "$BUILD/aggregate.zip" "$DEST/aggregate.zip"

echo "Deployed:"
echo "  entryPoint: $DEST/transform.py"
echo "  py-files:   $DEST/aggregate.zip"
