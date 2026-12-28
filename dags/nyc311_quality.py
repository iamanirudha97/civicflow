"""Quality gate for the daily metrics (assignment Part E).

Runs when nyc311_transform updates daily_311_metrics. For every date in the
event, it first removes the date's ready marker, then checks the date's raw,
curated and gold partitions. Only a date that passes every check gets its
marker back:

    s3://<data bucket>/nyc311/published/created_date=YYYY-MM-DD/_READY.json

A failed check fails the task (no retry: the data will not change), which
fires the NYC311_ALERT callback and leaves the date unpublished.
"""

import json
import tempfile
from datetime import timedelta
from pathlib import Path

import pendulum

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import Param, dag, get_current_context, task, task_group
from airflow.sdk.exceptions import AirflowFailException

from common.alerts import alert_on_failure
from common.config import (
    AWS_CONN_ID,
    daily_311_metrics,
    dates_from_events,
    nyc311_config,
)
from common.quality import download_partitions, ready_marker_key, run_checks


@dag(
    dag_id="nyc311_quality",
    start_date=pendulum.datetime(2024, 1, 1, tz="America/New_York"),
    schedule=[daily_311_metrics],
    catchup=False,
    # Same reason as nyc311_transform: with 1, events that arrive while a run
    # is active wait as pending events. Checks for different dates are
    # independent, so runs may overlap.
    max_active_runs=32,
    params={
        # Manual runs only: e.g. {"dates": ["2024-01-01"]}.
        "dates": Param([], type="array", items={"type": "string", "format": "date"}),
    },
    default_args={"on_failure_callback": alert_on_failure},
    tags=["civicflow", "quality", "nyc311"],
)
def nyc311_quality():

    @task
    def resolve_dates() -> list[str]:
        context = get_current_context()

        events = context["triggering_asset_events"].get(daily_311_metrics, [])
        extras = [dict(event.extra or {}) for event in events]

        # Each daily_311_metrics event lists all dates its transform run wrote.
        if any(not extra.get("partition_dates") for extra in extras):
            raise ValueError(f"daily_311_metrics event without partition_dates: {extras}")

        per_date = [
            {"partition_date": day}
            for extra in extras
            for day in extra["partition_dates"]
        ]

        dates = dates_from_events(per_date, context["params"]["dates"])

        print(f"daily_311_metrics events: {len(extras)} -> dates to check: {dates}")
        return dates

    @task_group
    def check_and_publish(day: str):

        # Retries cover S3 hiccups; failed checks raise AirflowFailException,
        # which skips the retries.
        @task(
            retries=2,
            retry_delay=timedelta(minutes=1),
            # One day is ~10 MB and checks take seconds; stop a hung task.
            execution_timeout=timedelta(minutes=15),
        )
        def run_quality_checks(day: str) -> dict:
            config = nyc311_config()
            bucket = config["bucket"]
            s3 = S3Hook(aws_conn_id=AWS_CONN_ID).get_conn()

            # Unpublish first, so a date that fails now is not left looking
            # ready from an earlier pass.
            s3.delete_object(Bucket=bucket, Key=ready_marker_key(day))

            with tempfile.TemporaryDirectory() as folder:
                download_partitions(s3, bucket, day, Path(folder))
                result = run_checks(
                    day,
                    Path(folder),
                    min_rows=config["quality_min_rows"],
                    max_rows=config["quality_max_rows"],
                )

            for check in result["checks"]:
                status = "PASS" if check["passed"] else "FAIL"
                print(f"{status} {check['name']}: {check['detail']}")
            print(f"flagged rows (not blocking): {result['flagged_rows']}")

            if not result["passed"]:
                failed = [c["name"] for c in result["checks"] if not c["passed"]]
                raise AirflowFailException(
                    f"Quality checks failed for {day}: {failed}; not published"
                )

            return result

        @task
        def publish(result: dict) -> None:
            context = get_current_context()
            bucket = nyc311_config()["bucket"]
            key = ready_marker_key(result["date"])

            marker = {
                **result,
                "checked_at": pendulum.now("UTC").isoformat(),
                "dag_run_id": context["run_id"],
            }

            S3Hook(aws_conn_id=AWS_CONN_ID).get_conn().put_object(
                Bucket=bucket,
                Key=key,
                Body=json.dumps(marker, indent=2).encode("utf-8"),
                ContentType="application/json",
            )
            print(f"Published s3://{bucket}/{key}")

        publish(run_quality_checks(day))

    # One check-then-publish pair per date; a failed date blocks only its
    # own publish.
    check_and_publish.expand(day=resolve_dates())


nyc311_quality()
