import pendulum
import requests

from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import dag, task, BaseHook


@dag(
    dag_id="test_connections",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["learning"],
)
def test_connections():

    @task
    def test_socrata_connection():
        connection = BaseHook.get_connection("nyc311_soda")

        host = connection.host
        app_token = connection.password

        if not app_token:
            raise ValueError("Socrata app token is missing")

        print(f"Connection ID: {connection.conn_id}")
        print(f"Host: {host}")
        print("App token retrieved successfully")

        response = requests.get(
            f"{host}/resource/erm2-nwe9.json",
            headers={"X-App-Token": app_token},
            params={"$limit": 1},
            timeout=60,
        )

        response.raise_for_status()

        records = response.json()

        print(f"HTTP status: {response.status_code}")
        print(f"Records retrieved: {len(records)}")

    #aws-connection smoke test
    @task
    def test_aws_connection():
        aws_hook = AwsBaseHook(
            aws_conn_id="aws_default",
            client_type="sts"
        )

        sts_client = aws_hook.get_conn()
        identity = sts_client.get_caller_identity()

        print(f"AWS Account: {identity['Account']}")
        print(f"IAM Identity: {identity['Arn']}")

        s3_hook = S3Hook(aws_conn_id="aws_default")
        s3_client = s3_hook.get_conn()

        response = s3_client.list_buckets()
        buckets = response["Buckets"]

        print(f"Total S3 buckets: {len(buckets)}")

        for bucket in buckets:
            print(f"Bucket: {bucket['Name']}")

        print("AWS connection validation successful")

    test_socrata_connection()
    test_aws_connection()

test_connections()