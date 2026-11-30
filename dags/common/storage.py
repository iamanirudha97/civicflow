import json
import boto3

def serialize_records(records: list[dict]) -> bytes:
    """Serialize records into UTF-8 encoded NDJSON."""

    ndjson = "\n".join(
        json.dumps(record, ensure_ascii=False)
        for record in records
    )

    if records:
        ndjson += "\n"

    return ndjson.encode("utf-8")

def upload_raw_records(
    s3_client,
    bucket_name: str,
    partition_date: str,
    records: list[dict]
) -> str:

    object_key = (
        f"nyc311/raw/dt={partition_date}/records.json"
    )

    payload = serialize_records(records)

    s3_client.put_object(
        Bucket=bucket_name,
        Key=object_key,
        Body=payload,
        ContentType="application/x-ndjson"
    )

    return object_key