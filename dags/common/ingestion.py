from datetime import datetime, timedelta

from .socrata import fetch_records, fetch_record_count
from .validation import validate_records
from .storage import upload_raw_records


def ingest_daily_records(
    partition_date: str,
    app_token: str,
    s3_client,
    bucket_name: str
) -> dict:

    start = datetime.strptime(partition_date, "%Y-%m-%d")
    end = start + timedelta(days=1)

    start_date = start.isoformat()
    end_date = end.isoformat()

    expected_count = fetch_record_count(
        start_date,
        end_date,
        app_token
    )

    records = fetch_records(
        start_date,
        end_date,
        app_token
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