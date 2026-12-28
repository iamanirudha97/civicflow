import requests

BASE_URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"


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

        response = requests.get(
            base_url,
            headers=headers,
            params=params,
            timeout=timeout
        )

        response.raise_for_status()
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

    response = requests.get(
        base_url,
        headers={"X-App-Token": app_token},
        params={"$select": "max(created_date) AS latest"},
        timeout=timeout
    )

    response.raise_for_status()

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

    response = requests.get(
        base_url,
        headers=headers,
        params=params,
        timeout=timeout
    )

    response.raise_for_status()

    result = response.json()

    return int(result[0]["total"])