from datetime import datetime


def validate_records(
    records: list[dict],
    expected_count: int,
    start_date: str,
    end_date: str
) -> None:

    if len(records) != expected_count:
        raise ValueError(
            f"Record count mismatch: "
            f"expected {expected_count}, got {len(records)}"
        )

    unique_keys = set()

    start = datetime.fromisoformat(start_date)
    end = datetime.fromisoformat(end_date)

    for record in records:

        unique_key = record.get("unique_key")

        if not unique_key:
            raise ValueError("Missing unique_key")

        if unique_key in unique_keys:
            raise ValueError(
                f"Duplicate unique_key: {unique_key}"
            )

        unique_keys.add(unique_key)

        created_date = record.get("created_date")

        if not created_date:
            raise ValueError("Missing created_date")

        created = datetime.fromisoformat(created_date)

        if not start <= created < end:
            raise ValueError(
                f"Record outside date window: {unique_key}"
            )

    print(f"Validation passed: {len(records)} records")