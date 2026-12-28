"""Build the static CivicFlow dashboard from the gold tables in S3.

Reads the gold partitions and the quality ready markers for a date range,
then writes PNG charts and one self-contained HTML page (charts, headline
numbers and a per-day table) to the output folder. Read-only on S3.

Usage:
  export AWS_PROFILE=civicflow
  uv run python scripts/build_dashboard.py --from 2024-01-01 --to 2024-01-31
  open docs/dashboard/index.html

Only additive gold metrics (counts) are summed across days. Medians and
P90s cannot be combined across days, so the resolution chart shows one day
(the last day of the range that has data).
"""

import argparse
import base64
import html
import json
import subprocess
import tempfile
from datetime import date, timedelta
from pathlib import Path

import boto3
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
from matplotlib.ticker import FuncFormatter  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent

GOLD_TABLES = [
    "daily_volume_trend",
    "complaints_by_type",
    "complaints_by_borough",
    "status_mix",
    "resolution_by_agency",
]

# Reference palette (dataviz skill, light mode): categorical slots in fixed
# order, chart chrome and ink.
BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"
BLUE_LIGHT = "#9dc8f7"
INK, INK_2 = "#191919", "#666666"
GRID, AXIS, SURFACE = "#e7e7e7", "#c2c2c2", "#ffffff"


# ---------------------------------------------------------------- data


def data_bucket() -> str:
    return subprocess.run(
        ["terraform", f"-chdir={ROOT / 'infra' / 'terraform'}", "output", "-raw", "data_bucket_name"],
        check=True, capture_output=True, text=True,
    ).stdout.strip()


def days_between(start: str, end: str) -> list[str]:
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    return [(first + timedelta(days=i)).isoformat() for i in range((last - first).days + 1)]


def load(s3, bucket: str, days: list[str], folder: Path) -> dict:
    """{table: {day: [rows]}} for days that have the table, plus markers."""

    tables: dict = {table: {} for table in GOLD_TABLES}
    markers: dict = {}

    for day in days:
        for table in GOLD_TABLES:
            prefix = f"nyc311/gold/{table}/created_date={day}/"
            items = s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", [])
            files = []
            for item in items:
                name = item["Key"][len(prefix):]
                if name.endswith(".parquet"):
                    local = folder / table / day / name
                    local.parent.mkdir(parents=True, exist_ok=True)
                    s3.download_file(bucket, item["Key"], str(local))
                    files.append(local)
            if files:
                tables[table][day] = pq.read_table(files).to_pylist()

        try:
            body = s3.get_object(
                Bucket=bucket, Key=f"nyc311/published/created_date={day}/_READY.json"
            )["Body"].read()
            markers[day] = json.loads(body)
        except s3.exceptions.NoSuchKey:
            pass

    return {"tables": tables, "markers": markers}


def summarise(data: dict) -> dict:
    tables = data["tables"]
    trend = {day: rows[0] for day, rows in tables["daily_volume_trend"].items()}
    days = sorted(trend)
    if not days:
        raise SystemExit("No gold data in the requested range")

    def total_by(table: str, key: str, value: str) -> dict:
        totals: dict = {}
        for rows in tables[table].values():
            for row in rows:
                totals[row[key]] = totals.get(row[key], 0) + row[value]
        return dict(sorted(totals.items(), key=lambda item: item[1], reverse=True))

    status: dict = {}
    for rows in tables["status_mix"].values():
        for row in rows:
            entry = status.setdefault(row["borough"], {"closed": 0, "open": 0, "unknown": 0})
            entry["closed"] += row["closed_requests"]
            entry["open"] += row["open_requests"]
            entry["unknown"] += row["unknown_requests"]

    resolution_days = sorted(tables["resolution_by_agency"])
    resolution_day = resolution_days[-1] if resolution_days else None

    counts = [trend[day]["request_count"] for day in days]
    busiest = max(days, key=lambda day: trend[day]["request_count"])
    closed = sum(entry["closed"] for entry in status.values())
    status_total = sum(sum(entry.values()) for entry in status.values())

    return {
        "days": days,
        "trend": trend,
        "by_type": total_by("complaints_by_type", "complaint_type", "request_count"),
        "by_borough": total_by("complaints_by_borough", "borough", "request_count"),
        "status": status,
        "resolution_day": resolution_day,
        "resolution": tables["resolution_by_agency"].get(resolution_day, []),
        "markers": data["markers"],
        "kpis": {
            "total": sum(counts),
            "days": len(days),
            "average": sum(counts) / len(days),
            "busiest_day": busiest,
            "busiest_count": trend[busiest]["request_count"],
            "closed_share": closed / status_total if status_total else 0.0,
            "published": sum(1 for day in days if day in data["markers"]),
        },
    }


# ---------------------------------------------------------------- charts


def styled_axes(figsize=(9, 4.2)):
    fig, ax = plt.subplots(figsize=figsize, dpi=150)
    fig.patch.set_facecolor(SURFACE)
    ax.set_facecolor(SURFACE)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(AXIS)
    ax.tick_params(colors=INK_2, labelsize=8, length=0)
    ax.grid(color=GRID, linewidth=0.6)
    ax.set_axisbelow(True)
    return fig, ax


def thousands(value, _position=None) -> str:
    return f"{value:,.0f}"


def save(fig, path: Path) -> None:
    fig.tight_layout()
    fig.savefig(path, facecolor=SURFACE)
    plt.close(fig)


def chart_daily(summary: dict, path: Path) -> None:
    days = summary["days"]
    trend = summary["trend"]
    counts = [trend[day]["request_count"] for day in days]
    rolling = [trend[day]["rolling_avg_7d"] for day in days]
    labels = [day[5:] for day in days]

    fig, ax = styled_axes()
    ax.grid(axis="x", visible=False)
    ax.bar(range(len(days)), counts, width=0.7, color=BLUE_LIGHT, label="Requests per day")
    ax.plot(range(len(days)), rolling, color=BLUE, linewidth=2, label="7-day rolling average")
    ax.annotate(
        f"{rolling[-1]:,.0f}", (len(days) - 1, rolling[-1]),
        xytext=(6, 0), textcoords="offset points", va="center", fontsize=8, color=INK,
    )
    step = max(1, len(days) // 10)
    ax.set_xticks(range(0, len(days), step), labels[::step])
    ax.yaxis.set_major_formatter(FuncFormatter(thousands))
    ax.set_ylabel("Requests", color=INK_2, fontsize=8)
    ax.legend(frameon=False, fontsize=8, labelcolor=INK_2, loc="upper left", ncols=2)
    ax.set_title("Daily 311 requests", loc="left", fontsize=11, color=INK)
    save(fig, path)


def chart_ranked(values: dict, title: str, path: Path, top: int | None = None) -> None:
    items = list(values.items())[:top] if top else list(values.items())
    names = [str(name).title() for name, _ in items][::-1]
    counts = [count for _, count in items][::-1]

    fig, ax = styled_axes(figsize=(9, 0.42 * len(items) + 1.1))
    ax.grid(axis="y", visible=False)
    ax.barh(names, counts, height=0.6, color=BLUE)
    ax.xaxis.set_major_formatter(FuncFormatter(thousands))
    ax.tick_params(axis="y", labelcolor=INK, labelsize=8)
    # Label only the largest bar; the axis carries the rest.
    ax.annotate(
        f"{counts[-1]:,}", (counts[-1], len(counts) - 1),
        xytext=(4, 0), textcoords="offset points", va="center", fontsize=8, color=INK,
    )
    ax.set_title(title, loc="left", fontsize=11, color=INK)
    save(fig, path)


def chart_status(status: dict, path: Path) -> None:
    order = sorted(status, key=lambda borough: sum(status[borough].values()))
    names = [borough.title() for borough in order]
    parts = [("closed", "Closed", BLUE), ("open", "Open", ORANGE), ("unknown", "Unknown", AQUA)]

    fig, ax = styled_axes(figsize=(9, 0.42 * len(order) + 1.3))
    ax.grid(axis="y", visible=False)
    left = [0] * len(order)
    for key, label, color in parts:
        values = [status[borough][key] for borough in order]
        if not any(values):
            continue
        ax.barh(names, values, left=left, height=0.6, color=color, label=label,
                edgecolor=SURFACE, linewidth=1.5)
        left = [a + b for a, b in zip(left, values)]
    ax.xaxis.set_major_formatter(FuncFormatter(thousands))
    ax.tick_params(axis="y", labelcolor=INK, labelsize=8)
    ax.legend(frameon=False, fontsize=8, labelcolor=INK_2, loc="lower right")
    ax.set_title("Request status by borough (status when processed)", loc="left", fontsize=11, color=INK)
    save(fig, path)


def chart_resolution(rows: list, day: str, path: Path) -> None:
    rows = sorted(
        (row for row in rows if row["median_resolution_hours"] is not None),
        key=lambda row: row["median_resolution_hours"],
    )
    names = [row["agency"] for row in rows]
    medians = [row["median_resolution_hours"] for row in rows]
    p90s = [row["p90_resolution_hours"] for row in rows]
    positions = list(range(len(rows)))

    fig, ax = styled_axes(figsize=(9, 0.42 * len(rows) + 1.3))
    ax.grid(axis="y", visible=False)
    ax.hlines(positions, medians, p90s, color=GRID, linewidth=2)
    ax.scatter(medians, positions, s=36, color=BLUE, label="Median", zorder=3,
               edgecolors=SURFACE, linewidths=1.5)
    ax.scatter(p90s, positions, s=36, color=ORANGE, label="90th percentile", zorder=3,
               edgecolors=SURFACE, linewidths=1.5)
    ax.set_xscale("symlog", linthresh=1)
    ax.xaxis.set_major_formatter(FuncFormatter(thousands))
    ax.set_yticks(positions, names)
    ax.tick_params(axis="y", labelcolor=INK, labelsize=8)
    ax.set_xlabel("Hours to close (log scale)", color=INK_2, fontsize=8)
    ax.legend(frameon=False, fontsize=8, labelcolor=INK_2, loc="lower right")
    ax.set_title(f"Resolution time by agency, requests created {day}", loc="left", fontsize=11, color=INK)
    save(fig, path)


# ---------------------------------------------------------------- page


def page(summary: dict, images: dict, date_from: str, date_to: str) -> str:
    kpi = summary["kpis"]
    tiles = [
        ("Total requests", f"{kpi['total']:,}"),
        ("Days with data", f"{kpi['days']}"),
        ("Average per day", f"{kpi['average']:,.0f}"),
        ("Busiest day", f"{kpi['busiest_count']:,}", kpi["busiest_day"]),
        ("Closed when processed", f"{kpi['closed_share']:.0%}"),
        ("Days published by quality gate", f"{kpi['published']} / {kpi['days']}"),
    ]
    tile_html = "".join(
        f'<div class="tile"><div class="label">{html.escape(t[0])}</div>'
        f'<div class="value">{html.escape(t[1])}</div>'
        + (f'<div class="note">{html.escape(t[2])}</div>' if len(t) > 2 else "")
        + "</div>"
        for t in tiles
    )

    def img(name: str, alt: str) -> str:
        data = base64.b64encode(images[name].read_bytes()).decode()
        return f'<figure><img src="data:image/png;base64,{data}" alt="{html.escape(alt)}"></figure>'

    rows = []
    for day in summary["days"]:
        trend = summary["trend"][day]
        marker = summary["markers"].get(day)
        flagged = marker.get("flagged_rows", {}) if marker else {}
        published = "Passed" if marker and marker.get("passed") else "Not checked"
        rows.append(
            f"<tr><td>{day}</td><td class='num'>{trend['request_count']:,}</td>"
            f"<td class='num'>{trend['rolling_avg_7d']:,.2f}</td>"
            f"<td class='num'>{trend['days_in_window']}</td><td>{published}</td>"
            f"<td class='num'>{flagged.get('closed_without_closed_date', '')}</td>"
            f"<td class='num'>{flagged.get('negative_resolution_time', '')}</td></tr>"
        )

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>CivicFlow — NYC 311 dashboard</title>
<style>
  body {{ margin: 0; background: #f9f9f9; color: {INK}; font: 14px/1.5 system-ui, -apple-system, "Segoe UI", sans-serif; }}
  main {{ max-width: 980px; margin: 0 auto; padding: 32px 20px 48px; }}
  h1 {{ font-size: 22px; margin: 0 0 4px; }}
  h2 {{ font-size: 16px; margin: 32px 0 8px; }}
  .sub {{ color: {INK_2}; margin: 0 0 24px; }}
  .tiles {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 12px; }}
  .tile {{ background: #fff; border: 1px solid rgba(11,11,11,.10); border-radius: 8px; padding: 12px 14px; }}
  .label {{ color: {INK_2}; font-size: 12px; }}
  .value {{ font-size: 22px; font-weight: 600; font-variant-numeric: tabular-nums; }}
  .note {{ color: {INK_2}; font-size: 12px; }}
  figure {{ margin: 16px 0 0; background: #fff; border: 1px solid rgba(11,11,11,.10); border-radius: 8px; padding: 8px; }}
  img {{ width: 100%; height: auto; display: block; }}
  table {{ width: 100%; border-collapse: collapse; background: #fff; font-size: 13px; }}
  th, td {{ padding: 6px 10px; border-bottom: 1px solid {GRID}; text-align: left; }}
  th {{ color: {INK_2}; font-weight: 500; }}
  .num {{ text-align: right; font-variant-numeric: tabular-nums; }}
  .foot {{ color: {INK_2}; font-size: 12px; margin-top: 24px; }}
</style>
</head>
<body>
<main>
<h1>NYC 311 service requests</h1>
<p class="sub">Requests created {date_from} to {date_to}, from the CivicFlow gold tables in S3 (America/New_York days).</p>
<div class="tiles">{tile_html}</div>
<h2>Volume</h2>
{img("daily", "Bar chart of daily request counts with the 7-day rolling average line")}
<h2>What people report</h2>
{img("types", "Bar chart of the ten most common complaint types")}
{img("boroughs", "Bar chart of requests by borough")}
<h2>Status and resolution</h2>
{img("status", "Stacked bar chart of closed, open and unknown requests by borough")}
{img("resolution", "Dot chart of median and 90th percentile resolution hours by agency")}
<h2>Per day</h2>
<table>
<thead><tr><th>Date</th><th class="num">Requests</th><th class="num">7-day average</th><th class="num">Days in window</th><th>Quality gate</th><th class="num">Closed without date</th><th class="num">Negative resolution</th></tr></thead>
<tbody>{''.join(rows)}</tbody>
</table>
<p class="foot">Counts are summed across days. Status is as of when each day was processed. Medians and percentiles cannot be combined across days, so the resolution chart shows one day; where an agency shows one dot, its median equals its 90th percentile. Old days look almost fully closed because they were processed long after the requests were made. "Not checked" means the day has no ready marker: it was loaded before the quality gate existed, or has not passed it.</p>
</main>
</body>
</html>
"""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--from", dest="date_from", default="2024-01-01")
    parser.add_argument("--to", dest="date_to", default="2024-01-31")
    parser.add_argument("--out", type=Path, default=ROOT / "docs" / "dashboard")
    parser.add_argument("--bucket", help="data bucket (default: terraform output)")
    args = parser.parse_args()

    bucket = args.bucket or data_bucket()
    s3 = boto3.client("s3")
    args.out.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory() as folder:
        data = load(s3, bucket, days_between(args.date_from, args.date_to), Path(folder))
    summary = summarise(data)

    images = {name: args.out / f"{name}.png" for name in ("daily", "types", "boroughs", "status", "resolution")}
    chart_daily(summary, images["daily"])
    chart_ranked(summary["by_type"], "Top 10 complaint types", images["types"], top=10)
    chart_ranked(summary["by_borough"], "Requests by borough", images["boroughs"])
    chart_status(summary["status"], images["status"])
    chart_resolution(summary["resolution"], summary["resolution_day"], images["resolution"])

    (args.out / "index.html").write_text(
        page(summary, images, args.date_from, args.date_to), encoding="utf-8"
    )
    print(json.dumps(summary["kpis"], indent=2))
    print(f"Dashboard written to {args.out / 'index.html'}")


if __name__ == "__main__":
    main()
