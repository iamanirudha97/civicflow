import pendulum

from airflow.sdk import dag, task, Variable


@dag(
    dag_id="test_variables",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["learning"],
)
def test_variables():

    @task
    def read_variables():
        page_size = Variable.get("nyc311_page_size")
        request_timeout = Variable.get("nyc311_request_timeout")

        print(f"Page size: {page_size}")
        print(f"Original type: {type(page_size)}")

        print(f"Request timeout: {request_timeout}")
        print(f"Original type: {type(request_timeout)}")

        page_size = int(page_size)
        request_timeout = int(request_timeout)

        print(f"Converted page size: {page_size}")
        print(f"Converted type: {type(page_size)}")

        print(f"Converted timeout: {request_timeout}")
        print(f"Converted type: {type(request_timeout)}")

    read_variables()


test_variables()