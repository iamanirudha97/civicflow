from datetime import datetime

from airflow.sdk import dag, task


@dag(
    dag_id="hello_airflow",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["learning"],
)
def hello_airflow():

    @task
    def ingest():
        return {
            "partition_date": "2024-01-01",
            "record_count": 7269,
            "bucket_name": "civicflow-data",
            "object_key": "nyc311/raw/dt=2024-01-01/records.json",
        }

    @task
    def transform(metadata):
        bucket = metadata["bucket_name"]
        key = metadata["object_key"]

        s3_uri = f"s3://{bucket}/{key}"

        print(f"Reading from: {s3_uri}")
        print(f"Expected records: {metadata['record_count']}")

    transform(ingest())


hello_airflow()