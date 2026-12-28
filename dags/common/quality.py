"""Data-quality checks for one partition date (assignment Part E).

The quality DAG downloads one date's raw, curated and gold partitions to a
temporary folder, runs every check on them, and publishes a ready marker only
when all checks pass. One day is about 10 MB, so the checks run in the
Airflow worker with pyarrow instead of on EMR.

pyarrow is imported inside the functions that need it, so the DAG still
parses (and reports a clear task error) if a worker is missing it.
"""

import json
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

NEW_YORK = ZoneInfo("America/New_York")

KNOWN_BOROUGHS = {
    "BRONX",
    "BROOKLYN",
    "MANHATTAN",
    "QUEENS",
    "STATEN ISLAND",
    "UNSPECIFIED",
}

# Gold tables whose total must equal the day's curated row count, and the
# column holding each table's per-group count.
GOLD_TOTALS = {
    "complaints_by_type": "request_count",
    "complaints_by_agency": "request_count",
    "complaints_by_borough": "request_count",
    "status_mix": "total_requests",
    "daily_volume_trend": "request_count",
}

# Rows the cleaning step flags but keeps: reported, never blocking.
FLAG_COLUMNS = [
    "invalid_closed_date",
    "invalid_latitude",
    "invalid_longitude",
    "negative_resolution_time",
    "closed_without_closed_date",
]


def partition_prefixes(day: str) -> dict:
    """S3 prefixes (under the data bucket) of everything one date produced."""

    return {
        "raw": f"nyc311/raw/dt={day}/",
        "curated": f"nyc311/curated/created_date={day}/",
        **{
            f"gold/{table}": f"nyc311/gold/{table}/created_date={day}/"
            for table in GOLD_TOTALS
        },
    }


def ready_marker_key(day: str) -> str:
    return f"nyc311/published/created_date={day}/_READY.json"


def download_partitions(s3_client, bucket: str, day: str, target: Path) -> None:
    """Copy one date's partitions to target/<name>/ (empty folder if none)."""

    for name, prefix in partition_prefixes(day).items():
        folder = target / name
        folder.mkdir(parents=True, exist_ok=True)

        paginator = s3_client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for item in page.get("Contents", []):
                file_name = item["Key"][len(prefix):]
                # Skip Spark's _SUCCESS and other marker files.
                if file_name and not file_name.startswith(("_", ".")):
                    s3_client.download_file(bucket, item["Key"], str(folder / file_name))


def _day_bounds_utc(day: str) -> tuple[datetime, datetime]:
    """[start, end) of a New York calendar day, as naive UTC datetimes.

    Spark writes created_timestamp as INT96, which pyarrow reads as naive UTC.
    """

    start = datetime.combine(date.fromisoformat(day), time(), NEW_YORK)
    end = datetime.combine(date.fromisoformat(day) + timedelta(days=1), time(), NEW_YORK)

    def to_utc(value: datetime) -> datetime:
        return value.astimezone(timezone.utc).replace(tzinfo=None)

    return to_utc(start), to_utc(end)


def _parquet_files(folder: Path) -> list[Path]:
    return sorted(folder.glob("*.parquet"))


def run_checks(day: str, local: Path, min_rows: int, max_rows: int) -> dict:
    """Run every check on the partitions in `local`; never raises on bad data.

    Returns {"date", "passed", "checks": [{"name", "passed", "detail"}],
    "flagged_rows": {...}}.
    """

    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    checks = []

    def record(name: str, passed: bool, detail: str) -> None:
        checks.append({"name": name, "passed": bool(passed), "detail": detail})

    curated_files = _parquet_files(local / "curated")
    raw_files = sorted((local / "raw").glob("*.json"))

    if not curated_files or not raw_files:
        record(
            "partitions_exist",
            False,
            f"raw files: {len(raw_files)}, curated files: {len(curated_files)}",
        )
        return {"date": day, "passed": False, "checks": checks, "flagged_rows": {}}

    curated = pq.read_table(curated_files)
    rows = curated.num_rows

    # 1. Row count within the fixed limits.
    record(
        "row_count_in_bounds",
        min_rows <= rows <= max_rows,
        f"{rows} curated rows, allowed {min_rows}..{max_rows}",
    )

    # 2. No rows lost: curated holds every distinct raw unique_key.
    raw_keys = set()
    for raw_file in raw_files:
        with raw_file.open(encoding="utf-8") as lines:
            for line in lines:
                if line.strip():
                    raw_keys.add(json.loads(line).get("unique_key"))
    raw_keys.discard(None)
    record(
        "no_rows_lost",
        rows == len(raw_keys),
        f"{rows} curated rows vs {len(raw_keys)} distinct raw unique_key",
    )

    # 3. Keys are never empty.
    null_counts = {
        column: curated.column(column).null_count
        for column in ("unique_key", "created_timestamp")
    }
    record(
        "no_null_keys",
        not any(null_counts.values()),
        f"nulls: {null_counts}",
    )

    # 4. unique_key appears once.
    distinct_keys = pc.count_distinct(curated.column("unique_key")).as_py()
    record(
        "no_duplicate_keys",
        distinct_keys == rows,
        f"{rows} rows, {distinct_keys} distinct unique_key",
    )

    # 5. Every row was created on this New York day.
    start, end = _day_bounds_utc(day)
    bounds = pc.min_max(curated.column("created_timestamp")).as_py()
    earliest, latest = bounds["min"], bounds["max"]
    record(
        "rows_on_partition_day",
        earliest is not None and start <= earliest and latest < end,
        f"created_timestamp UTC {earliest} .. {latest}, day is {start} .. {end}",
    )

    # 6. Gold totals agree with the curated row count.
    totals = {}
    for table, column in GOLD_TOTALS.items():
        files = _parquet_files(local / "gold" / table)
        totals[table] = (
            pc.sum(pq.read_table(files).column(column)).as_py() if files else None
        )
    record(
        "gold_totals_match_curated",
        all(total == rows for total in totals.values()),
        f"curated {rows}, gold totals {totals}",
    )

    # 7. Only known boroughs.
    boroughs = set(pc.unique(curated.column("borough")).to_pylist())
    unknown = sorted(str(value) for value in boroughs - KNOWN_BOROUGHS)
    record("known_boroughs", not unknown, f"unknown boroughs: {unknown}")

    flagged = {
        column: pc.sum(curated.column(column)).as_py() or 0
        for column in FLAG_COLUMNS
        if column in curated.column_names
    }

    return {
        "date": day,
        "passed": all(check["passed"] for check in checks),
        "checks": checks,
        "flagged_rows": flagged,
    }
