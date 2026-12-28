from datetime import datetime, timedelta

from .socrata import (
    BASE_URL,
    fetch_records,
    fetch_record_count,
    fetch_latest_created_date
)
from .validation import validate_records
from .storage import upload_raw_records


def source_has_published(
    partition_date: str,
    app_token: str,
    timeout: int = 60,
    base_url: str = BASE_URL
) -> bool:
    """True once the source holds records created after the day ended.

    The city publishes with a delay, so a day fetched right after midnight is
    incomplete. A record created after the day's end proves a publish happened
    after the day closed.
    """

    day_end = (
        datetime.strptime(partition_date, "%Y-%m-%d")
        + timedelta(days=1)
    )

    latest = fetch_latest_created_date(
        app_token,
        timeout=timeout,
        base_url=base_url
    )

    ready = (
        latest is not None
        and datetime.fromisoformat(latest) >= day_end
    )

    print(
        f"Partition {partition_date}: source latest created_date "
        f"{latest}, needs >= {day_end.isoformat()} -> ready={ready}"
    )

    return ready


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
        base_url=base_url
    )

    # NYC never has a day without 311 requests: zero means "not published",
    # so fail (and let Airflow retry) instead of writing an empty partition.
    if expected_count == 0:
        raise ValueError(
            f"Source has 0 records for {partition_date}; "
            "refusing to write an empty partition"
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