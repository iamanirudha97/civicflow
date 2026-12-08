import pendulum
from datetime import timedelta

from airflow.sdk import dag, task, Variable, BaseHook, Asset
from airflow.sdk import get_current_context
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.timetables.interval import CronDataIntervalTimetable

from common.ingestion import ingest_daily_records

raw_311 = Asset("raw_311")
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
    tags=["civicflow", "ingestion", "nyc311"]
)
def nyc311_ingest():

    @task(
        retries=3,
        retry_delay=timedelta(minutes=2),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=15),
        pool="socrata_pool",
        pool_slots=1,
        outlets=[raw_311],
    )
    def ingest():
        context = get_current_context()

        data_interval_start = context.get("data_interval_start")

        if data_interval_start is None:
            raise ValueError("Data interval start is missing")

        partition_date = (
            data_interval_start
            .in_timezone("America/New_York")
            .to_date_string()
        )

        connection = BaseHook.get_connection("nyc311_soda")

        app_token = connection.password
        host = connection.host

        if not host:
            raise ValueError("Socrata host is missing")
        
        base_url = (
            f"{host.rstrip('/')}"
            "/resource/erm2-nwe9.json"
        )

        if not app_token:
            raise ValueError("Socrata app token is missing")

        page_size = int(Variable.get("nyc311_page_size"))
        timeout = int(Variable.get("nyc311_request_timeout"))
        bucket_name = Variable.get("nyc311_data_bucket")

        s3_hook = S3Hook(aws_conn_id="aws_default")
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

    ingest()


nyc311_ingest()