import pendulum
from datetime import timedelta

from airflow.sdk import dag, task, get_current_context
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.timetables.interval import CronDataIntervalTimetable

from common.alerts import alert_on_failure
from common.config import (
    AWS_CONN_ID,
    nyc311_config,
    raw_311,
    soda_app_token,
    soda_base_url,
)
from common.ingestion import ingest_daily_records, source_has_published


def _partition_date(context) -> str:
    data_interval_start = context.get("data_interval_start")

    if data_interval_start is None:
        raise ValueError("Data interval start is missing")

    return (
        data_interval_start
        .in_timezone("America/New_York")
        .to_date_string()
    )


@dag(
    dag_id="nyc311_ingest",
    start_date=pendulum.datetime(
        2024, 1, 1, tz="America/New_York"
    ),
    schedule=CronDataIntervalTimetable(
        "0 0 * * *",
        timezone="America/New_York"
    ),
    catchup=False,
    max_active_runs=1,
    default_args={"on_failure_callback": alert_on_failure},
    tags=["civicflow", "ingestion", "nyc311"]
)
def nyc311_ingest():

    # Wait until the city has published the whole day. Reschedule mode frees
    # the worker slot between checks. Historical days pass on the first check.
    @task.sensor(
        poke_interval=30 * 60,
        timeout=48 * 60 * 60,
        mode="reschedule",
        retries=3,
        retry_delay=timedelta(minutes=5),
    )
    def wait_for_source_publish() -> bool:
        context = get_current_context()
        partition_date = _partition_date(context)
        config = nyc311_config()

        return source_has_published(
            partition_date,
            soda_app_token(),
            timeout=int(config["request_timeout"]),
            base_url=soda_base_url(config)
        )

    @task(
        retries=3,
        retry_delay=timedelta(minutes=2),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=15),
        # A day takes 1-3 minutes; a hung download must not hold a
        # socrata_pool slot forever.
        execution_timeout=timedelta(minutes=30),
        pool="socrata_pool",
        pool_slots=1,
        outlets=[raw_311],
    )
    def ingest():
        context = get_current_context()
        partition_date = _partition_date(context)
        config = nyc311_config()

        app_token = soda_app_token()
        base_url = soda_base_url(config)
        page_size = int(config["page_size"])
        timeout = int(config["request_timeout"])
        bucket_name = config["bucket"]

        s3_hook = S3Hook(aws_conn_id=AWS_CONN_ID)
        s3_client = s3_hook.get_conn()

        print(f"Partition date: {partition_date}")
        print(f"Page size: {page_size}")
        print(f"Request timeout: {timeout}")
        print(f"Destination bucket: {bucket_name}")

        result = ingest_daily_records(
            partition_date=partition_date,
            app_token=app_token,
            s3_client=s3_client,
            bucket_name=bucket_name,
            page_size=page_size,
            timeout=timeout,
            base_url=base_url
        )

        context["outlet_events"][raw_311].extra = {
            "partition_date": result["partition_date"],
            "record_count": result["record_count"],
            "bucket_name": result["bucket_name"],
            "object_key": result["object_key"],
        }

        print(f"Ingestion completed: {result}")
        return result

    wait_for_source_publish() >> ingest()


nyc311_ingest()