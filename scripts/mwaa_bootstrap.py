"""Create the Airflow Variables, pools and Connections on MWAA.

Uses MWAA's InvokeRestApi (Airflow REST API through IAM), so nothing is
typed into the UI and no secrets are stored in the repo:
  - Variable values come from `terraform output` and mwaa/variables.example.json
  - the SODA app token comes from the SOCRATA_APP_TOKEN environment variable

Safe to re-run: existing items are updated.

Usage:
  export AWS_PROFILE=civicflow SOCRATA_APP_TOKEN=...
  uv run python scripts/mwaa_bootstrap.py
"""

import json
import os
import subprocess
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parent.parent
TF_DIR = ROOT / "infra" / "terraform"


def tf_output(name: str) -> str:
    return subprocess.run(
        ["terraform", f"-chdir={TF_DIR}", "output", "-raw", name],
        check=True, capture_output=True, text=True,
    ).stdout.strip()


class Mwaa:
    def __init__(self, env_name: str):
        self.client = boto3.client("mwaa", region_name="us-east-1")
        self.env = env_name

    def call(self, method: str, path: str, body: dict | None = None) -> dict:
        kwargs = {"Name": self.env, "Method": method, "Path": path}
        if body is not None:
            kwargs["Body"] = body
        return self.client.invoke_rest_api(**kwargs)

    def upsert(self, collection: str, key: str, body: dict) -> str:
        """POST to create; on conflict, PATCH the existing item."""
        try:
            self.call("POST", f"/{collection}", body)
            return "created"
        except self.client.exceptions.RestApiClientException as error:
            if error.response.get("RestApiStatusCode") != 409:
                raise
            self.call("PATCH", f"/{collection}/{key}", body)
            return "updated"


def main() -> None:
    token = os.environ.get("SOCRATA_APP_TOKEN")
    if not token:
        raise SystemExit("Set SOCRATA_APP_TOKEN first")

    data_bucket = tf_output("data_bucket_name")
    artifacts = tf_output("artifacts_bucket_name")

    variables = json.loads((ROOT / "mwaa" / "variables.example.json").read_text())
    variables["nyc311_config"]["bucket"] = data_bucket
    variables["nyc311_emr"].update(
        application_id=tf_output("emr_application_id"),
        job_role_arn=tf_output("emr_job_role_arn"),
        spark_script=f"s3://{artifacts}/spark/transform.py",
        py_files=f"s3://{artifacts}/spark/aggregate.zip",
    )

    mwaa = Mwaa(tf_output("mwaa_environment_name"))

    for key, value in variables.items():
        state = mwaa.upsert("variables", key, {"key": key, "value": json.dumps(value)})
        print(f"variable   {key}: {state}")

    # include_deferred: a deferred task (waiting on EMR in the triggerer) keeps
    # its slot, so emr_pool really allows one running EMR job at a time.
    pools = {
        "socrata_pool": (2, False, "Limits concurrent NYC 311 Socrata ingestion tasks"),
        "emr_pool": (1, True, "One EMR Serverless transform job at a time"),
    }
    for name, (slots, include_deferred, description) in pools.items():
        state = mwaa.upsert(
            "pools", name,
            {"name": name, "slots": slots, "description": description,
             "include_deferred": include_deferred},
        )
        print(f"pool       {name} ({slots}): {state}")

    connections = {
        "nyc311_soda": {
            "connection_id": "nyc311_soda",
            "conn_type": "http",
            "host": "https://data.cityofnewyork.us",
            "extra": json.dumps({"headers": {"X-App-Token": token}}),
        },
        # No keys: boto falls back to the MWAA execution role.
        "aws_default": {
            "connection_id": "aws_default",
            "conn_type": "aws",
            "extra": json.dumps({"region_name": "us-east-1"}),
        },
    }
    for conn_id, body in connections.items():
        state = mwaa.upsert("connections", conn_id, body)
        print(f"connection {conn_id}: {state}")


if __name__ == "__main__":
    main()
