"""Runtime configuration for the NYC 311 DAGs.

Everything here is read inside tasks, never at DAG-parse time, so the
scheduler does not hit the metadata DB for Variables on every parse.

Variables (JSON, see mwaa/variables.example.json):
  nyc311_config - bucket, SODA base URL, dataset id, page size, timeout,
                  quality row-count limits (quality_min_rows/max_rows)
  nyc311_emr    - EMR Serverless app id, job role, script paths, Spark settings

Connections (see mwaa/connections.md):
  nyc311_soda - HTTP; app token in extra {"headers": {"X-App-Token": ...}}
  aws_default - AWS; on MWAA it uses the environment's execution role
"""

from datetime import date

from airflow.sdk import Asset, BaseHook, Variable

# Assets that chain the DAGs by data availability.
raw_311 = Asset("raw_311")
daily_311_metrics = Asset("daily_311_metrics")

SODA_CONN_ID = "nyc311_soda"
AWS_CONN_ID = "aws_default"


def nyc311_config() -> dict:
    return Variable.get("nyc311_config", deserialize_json=True)


def emr_config() -> dict:
    return Variable.get("nyc311_emr", deserialize_json=True)


def soda_base_url(config: dict) -> str:
    """e.g. https://data.cityofnewyork.us/resource/erm2-nwe9.json"""
    return f"{config['soda_base'].rstrip('/')}/{config['dataset_id']}.json"


def soda_app_token() -> str:
    connection = BaseHook.get_connection(SODA_CONN_ID)
    token = connection.extra_dejson.get("headers", {}).get("X-App-Token")

    if not token:
        raise ValueError(
            f"Connection {SODA_CONN_ID} has no headers.X-App-Token in its extra"
        )

    return token


def lake_paths(bucket: str) -> dict:
    root = f"s3://{bucket}/nyc311"
    return {
        "raw": f"{root}/raw/",
        "curated": f"{root}/curated/",
        "gold": f"{root}/gold/",
    }


def dates_from_events(extras: list[dict], manual_dates: list[str]) -> list[str]:
    """Partition dates to transform, from raw_311 event extras or a manual list.

    An asset-triggered run can carry several events (e.g. during a backfill,
    ingestion finishes days while a transform run is busy), and the same date
    can appear twice when a day is re-ingested. Returns sorted unique dates.
    """

    values = list(manual_dates) or [
        extra.get("partition_date") for extra in extras
    ]

    if any(not value for value in values):
        raise ValueError(f"Event without partition_date: {extras}")

    dates = sorted({date.fromisoformat(value).isoformat() for value in values})

    if not dates:
        raise ValueError("No partition dates: no raw_311 events and no manual dates")

    return dates
