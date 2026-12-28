"""Snapshot one date's lake output and compare it with a later run.

Proves a backfill reproduces a date exactly (assignment Part D, "Proof").

  snapshot: download raw, curated and every gold table for the date
  compare:  download the current output and diff it against a snapshot:
            row counts and an exact row-by-row comparison per table

Usage:
  export AWS_PROFILE=civicflow
  uv run python scripts/compare_partitions.py snapshot 2024-01-03 evidence/before
  ... run the backfill ...
  uv run python scripts/compare_partitions.py compare  2024-01-03 evidence/before
"""

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
GOLD_TABLES = [
    "complaints_by_type",
    "complaints_by_agency",
    "complaints_by_borough",
    "resolution_by_type",
    "resolution_by_agency",
    "status_mix",
    "top_complaints_by_borough",
    "daily_volume_trend",
]


def data_bucket() -> str:
    return subprocess.run(
        ["terraform", f"-chdir={ROOT / 'infra' / 'terraform'}", "output", "-raw", "data_bucket_name"],
        check=True, capture_output=True, text=True,
    ).stdout.strip()


def download(day: str, target: Path) -> None:
    root = f"s3://{data_bucket()}/nyc311"
    prefixes = {
        "raw": f"raw/dt={day}/",
        "curated": f"curated/created_date={day}/",
        **{f"gold/{t}": f"gold/{t}/created_date={day}/" for t in GOLD_TABLES},
    }
    for name, prefix in prefixes.items():
        subprocess.run(
            ["aws", "s3", "sync", "--quiet", "--delete", f"{root}/{prefix}", str(target / name)],
            check=True,
        )


def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "America/New_York")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    return session


def table(session, path: Path):
    return session.read.parquet(str(path))


def compare(day: str, before: Path) -> bool:
    with tempfile.TemporaryDirectory() as tmp:
        after = Path(tmp)
        download(day, after)
        session = spark()

        raw_before = sum(1 for _ in open(before / "raw" / "records.json"))
        raw_after = sum(1 for _ in open(after / "raw" / "records.json"))
        results = [{"table": "raw (NDJSON lines)", "before": raw_before, "after": raw_after,
                    "identical": (before / "raw" / "records.json").read_bytes()
                    == (after / "raw" / "records.json").read_bytes()}]

        for name in ["curated"] + [f"gold/{t}" for t in GOLD_TABLES]:
            b = table(session, before / name)
            a = table(session, after / name).select(b.columns)
            same = b.exceptAll(a).count() == 0 and a.exceptAll(b).count() == 0
            results.append({"table": name, "before": b.count(), "after": a.count(), "identical": same})

        trend_b = table(session, before / "gold/daily_volume_trend").first()
        trend_a = table(session, after / "gold/daily_volume_trend").first()

    width = max(len(r["table"]) for r in results)
    for r in results:
        print(f"{r['table']:{width}s}  before={r['before']:6d}  after={r['after']:6d}  identical={r['identical']}")
    print(f"rolling_avg_7d  before={trend_b.rolling_avg_7d}  after={trend_a.rolling_avg_7d}")

    ok = all(r["identical"] for r in results)
    print("RESULT:", "IDENTICAL" if ok else "DIFFERENT")
    print(json.dumps({"date": day, "identical": ok, "tables": results}))
    return ok


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["snapshot", "compare"])
    parser.add_argument("date")
    parser.add_argument("snapshot_dir", type=Path)
    args = parser.parse_args()

    if args.mode == "snapshot":
        download(args.date, args.snapshot_dir)
        print(f"Snapshot of {args.date} saved to {args.snapshot_dir}")
    else:
        sys.exit(0 if compare(args.date, args.snapshot_dir) else 1)


if __name__ == "__main__":
    main()
