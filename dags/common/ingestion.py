from datetime import datetime, timedelta

from .socrata import BASE_URL, fetch_records, fetch_record_count
from .validation import validate_records
from .storage import upload_raw_records


def ingest_daily_records(
    partition_date: str,
    app_token: str,
    s3_client,
    bucket_name: str,
    page_size: int = 2000,
    timeout: int = 60,
    base_url: str = BASE_URL
) -> dict:

    start = datetime.strptime(partition_date, "%Y-%m-%d")
    end = start + timedelta(days=1)

    start_date = start.isoformat()
    end_date = end.isoformat()

    expected_count = fetch_record_count(
        start_date,
        end_date,
        app_token,
        timeout=timeout,
        base_url=BASE_URL
    )

    records = fetch_records(
        start_date,
        end_date,
        app_token,
        page_size=page_size,
        timeout=timeout,
        base_url=base_url
    )

    validate_records(
        records,
        expected_count,
        start_date,
        end_date
    )

    object_key = upload_raw_records(
        s3_client,
        bucket_name,
        partition_date,
        records
    )

    return {
        "partition_date": partition_date,
        "record_count": len(records),
        "bucket_name": bucket_name,
        "object_key": object_key
    }