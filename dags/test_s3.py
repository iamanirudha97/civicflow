import pendulum

from airflow.sdk import dag, task, Variable
from airflow.providers.amazon.aws.hooks.s3 import S3Hook


@dag(
    dag_id="test_s3",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["learning"],
)
def test_s3():

    @task
    def validate_s3():

        bucket_name = Variable.get("nyc311_data_bucket")

        s3_hook = S3Hook(aws_conn_id="aws_default")

        object_key = "_tests/airflow_connectivity.txt"
        payload = "CivicFlow S3 connectivity test"

        # Upload
        s3_hook.load_string(
            string_data=payload,
            key=object_key,
            bucket_name=bucket_name,
            replace=True,
        )

        print("Object uploaded successfully")

        # Verify existence
        if not s3_hook.check_for_key(
            key=object_key,
            bucket_name=bucket_name,
        ):
            raise RuntimeError("Uploaded object not found")

        print("Object existence verified")

        # Read
        retrieved_payload = s3_hook.read_key(
            key=object_key,
            bucket_name=bucket_name,
        )

        # Validate
        if retrieved_payload != payload:
            raise ValueError("Object content mismatch")

        print("Object content validated")

        # Delete
        s3_hook.delete_objects(
            bucket=bucket_name,
            keys=[object_key],
        )

        # Verify deletion
        if s3_hook.check_for_key(
            key=object_key,
            bucket_name=bucket_name,
        ):
            raise RuntimeError("Object deletion failed")

        print("Object deleted successfully")
        print("S3 connectivity validation successful")

    validate_s3()


test_s3()