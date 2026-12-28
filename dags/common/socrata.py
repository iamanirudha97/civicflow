import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

BASE_URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"

# Per-request retry for transient errors: a 429 or 5xx on page 5 retries
# page 5 instead of failing the task and re-downloading pages 1-4. Waits
# 2, 4, 8, 16 s (capped at 120 s) or the server's Retry-After header.
# After the last try the error is raised, and the Airflow task retry (with
# exponential backoff) is the second safety net.
RETRY = Retry(
    total=5,
    backoff_factor=2,
    backoff_max=120,
    status_forcelist=(429, 500, 502, 503, 504),
    allowed_methods=frozenset(["GET"]),
    respect_retry_after_header=True,
    raise_on_status=False,
)


def _get(url: str, headers: dict, params: dict, timeout: int) -> requests.Response:
    with requests.Session() as session:
        session.mount("https://", HTTPAdapter(max_retries=RETRY))
        session.mount("http://", HTTPAdapter(max_retries=RETRY))
        response = session.get(url, headers=headers, params=params, timeout=timeout)

    response.raise_for_status()
    return response


def fetch_records(
    start_date: str,
    end_date: str,
    app_token: str,
    page_size: int = 2000,
    timeout: int = 60,
    base_url: str = BASE_URL
):
    headers = {
        "X-App-Token": app_token
    }

    offset = 0
    all_records = []

    while True:
        params = {
            "$where": (
                f"created_date >= '{start_date}' "
                f"AND created_date < '{end_date}'"
            ),
            "$order": "created_date ASC, unique_key ASC",
            "$limit": page_size,
            "$offset": offset
        }

        response = _get(base_url, headers=headers, params=params, timeout=timeout)
        records = response.json()

        print(
            f"Offset: {offset} | "
            f"Records received: {len(records)}"
        )

        all_records.extend(records)

        if len(records) < page_size:
            break

        offset += page_size

    return all_records



def fetch_latest_created_date(
    app_token: str,
    timeout: int = 60,
    base_url: str = BASE_URL
) -> str | None:
    """Return the newest created_date the source has published, e.g. '2026-12-25T03:01:44.000'."""

    response = _get(
        base_url,
        headers={"X-App-Token": app_token},
        params={"$select": "max(created_date) AS latest"},
        timeout=timeout,
    )

    result = response.json()

    return result[0].get("latest") if result else None


def fetch_record_count(
    start_date: str,
    end_date: str,
    app_token: str,
    timeout: int = 60,
    base_url: str = BASE_URL
) -> int:

    headers = {
        "X-App-Token": app_token
    }

    params = {
        "$select": "count(*) AS total",
        "$where": (
            f"created_date >= '{start_date}' "
            f"AND created_date < '{end_date}'"
        )
    }

    response = _get(base_url, headers=headers, params=params, timeout=timeout)

    result = response.json()

    return int(result[0]["total"])