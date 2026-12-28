from datetime import timedelta

import pendulum

from airflow.sdk import Param, dag, get_current_context, task
from common.alerts import alert_on_failure
from common.config import (
    AWS_CONN_ID,
    daily_311_metrics,
    dates_from_events,
    emr_config,
    lake_paths,
    nyc311_config,
    raw_311,
)
from common.emr import EmrServerlessJobOperator

# How long one EMR job may take before the task fails: 30 s x 120 = 1 hour.
EMR_WAITER_DELAY_SECONDS = 30
EMR_WAITER_MAX_ATTEMPTS = 120
EMR_JOB_TIMEOUT_MINUTES = EMR_WAITER_DELAY_SECONDS * EMR_WAITER_MAX_ATTEMPTS // 60


@dag(
    dag_id="nyc311_transform",
    start_date=pendulum.datetime(2024, 1, 1, tz="America/New_York"),
    schedule=[raw_311],
    catchup=False,
    # Not 1: with max_active_runs=1, raw_311 events that arrive while a run is
    # active are not run; they wait as pending events until a later run picks
    # them up (Phase 7: 31 events gave 2 runs, then one run with 30 dates).
    # Every event gets its own run instead; EMR jobs are still one at a time
    # through emr_pool (1 slot, include_deferred=True), because each job
    # rewrites the rolling trend for D..D+6. Keep this >= the largest backfill.
    max_active_runs=32,
    params={
        # Manual runs only: e.g. {"dates": ["2024-01-01"]}. Asset-triggered
        # runs leave this empty and take the dates from the raw_311 events.
        "dates": Param([], type="array", items={"type": "string", "format": "date"}),
    },
    default_args={"on_failure_callback": alert_on_failure},
    tags=["civicflow", "transformation", "nyc311"],
)
def nyc311_transform():

    @task
    def resolve_dates() -> list[str]:
        context = get_current_context()

        events = context["triggering_asset_events"].get(raw_311, [])
        extras = [dict(event.extra or {}) for event in events]

        dates = dates_from_events(extras, context["params"]["dates"])

        print(f"raw_311 events: {len(extras)} -> partition dates: {dates}")
        return dates

    @task
    def build_jobs(dates: list[str]) -> list[dict]:
        """One EMR job request per date, from the Variables."""

        config = nyc311_config()
        emr = emr_config()
        paths = lake_paths(config["bucket"])

        return [
            {
                "name": f"nyc311-transform-{day}",
                "application_id": emr["application_id"],
                "execution_role_arn": emr["job_role_arn"],
                "job_driver": {
                    "sparkSubmit": {
                        "entryPoint": emr["spark_script"],
                        "entryPointArguments": [
                            "--dates", day,
                            "--raw", paths["raw"],
                            "--curated", paths["curated"],
                            "--gold", paths["gold"],
                        ],
                        "sparkSubmitParameters": (
                            f"--py-files {emr['py_files']} "
                            f"{emr['spark_submit_parameters']}"
                        ),
                    }
                },
                # EMR stops the job itself after the same hour Airflow waits,
                # instead of the 12-hour AWS default, even if Airflow lost
                # track of it.
                "config": {"executionTimeoutMinutes": EMR_JOB_TIMEOUT_MINUTES},
            }
            for day in dates
        ]

    # One mapped task instance per date, run one after another. Deferrable:
    # while EMR runs, the wait happens in the triggerer, not a worker slot.
    # The operator returns the EMR job run id, which lands in XCom.
    # EmrServerlessJobOperator fixes the provider's failure path (see
    # common/emr.py): the alert names the job and EMR's error.
    run_spark = EmrServerlessJobOperator.partial(
        task_id="run_spark",
        aws_conn_id=AWS_CONN_ID,
        deferrable=True,
        waiter_delay=EMR_WAITER_DELAY_SECONDS,
        waiter_max_attempts=EMR_WAITER_MAX_ATTEMPTS,
        pool="emr_pool",
        max_active_tis_per_dagrun=1,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    @task(outlets=[daily_311_metrics])
    def publish_metrics(dates: list[str], job_run_ids) -> None:
        context = get_current_context()

        context["outlet_events"][daily_311_metrics].extra = {
            "partition_dates": dates,  # pyrefly: ignore[bad-assignment]
            "emr_job_run_ids": list(job_run_ids),
        }

        print(f"daily_311_metrics updated for {dates}")

    dates = resolve_dates()
    jobs = run_spark.expand_kwargs(build_jobs(dates))  # pyrefly: ignore[bad-argument-type]
    publish_metrics(dates, jobs.output)  # pyrefly: ignore[bad-argument-type]


nyc311_transform()
