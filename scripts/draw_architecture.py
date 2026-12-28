"""Draw docs/architecture.png: the CivicFlow system as built.

Usage: uv run python scripts/draw_architecture.py
"""

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

OUT = Path(__file__).resolve().parent.parent / "docs" / "architecture.png"

INK, INK_2 = "#191919", "#666666"
BLUE, ORANGE, AQUA, VIOLET = "#257de0", "#f47230", "#00b894", "#6a4ce2"
FILL = {"blue": "#e6f0fc", "orange": "#fdeee6", "aqua": "#e0f6f1", "violet": "#eeeafc", "gray": "#f3f3f3"}
EDGE = {"blue": BLUE, "orange": ORANGE, "aqua": AQUA, "violet": VIOLET, "gray": "#9c9c9c"}

fig, ax = plt.subplots(figsize=(17, 12.5), dpi=150)
ax.set_xlim(0, 170)
ax.set_ylim(0, 125)
ax.axis("off")
fig.patch.set_facecolor("white")


def box(x, y, w, h, title, lines=(), tone="gray", title_size=10, line_size=8, dashed=False):
    ax.add_patch(FancyBboxPatch(
        (x, y), w, h, boxstyle="round,pad=0,rounding_size=1.2",
        facecolor=FILL[tone], edgecolor=EDGE[tone], linewidth=1.4,
        linestyle="--" if dashed else "-",
    ))
    ax.text(x + 1.5, y + h - 2.2, title, fontsize=title_size, fontweight="bold", color=INK, va="top")
    for i, line in enumerate(lines):
        ax.text(x + 1.5, y + h - 6.2 - i * LINE, line, fontsize=line_size, color=INK_2, va="top")


def arrow(start, end, label=None, color=INK_2, label_at=0.5, offset=(0, 1.2), style="-|>", rad=0.0, dashed=False):
    ax.add_patch(FancyArrowPatch(
        start, end, arrowstyle=style, mutation_scale=12, color=color, linewidth=1.3,
        connectionstyle=f"arc3,rad={rad}", linestyle="--" if dashed else "-",
    ))
    if label:
        lx = start[0] + (end[0] - start[0]) * label_at + offset[0]
        ly = start[1] + (end[1] - start[1]) * label_at + offset[1]
        ax.text(lx, ly, label, fontsize=7.5, color=INK, ha="center", va="bottom",
                bbox=dict(boxstyle="round,pad=0.2", facecolor="white", edgecolor="none"))


LINE = 2.8


def h(n):
    """Box height that fits a title and n text lines."""
    return 7.0 + n * LINE


ax.text(2, 123, "CivicFlow — NYC 311 batch pipeline on AWS (us-east-1)", fontsize=15, fontweight="bold", color=INK, va="top")
ax.text(2, 119, "As built: Airflow 3.3.1 on MWAA, Spark 4.0.2 on EMR Serverless, S3 lake; all infrastructure in Terraform",
        fontsize=9, color=INK_2, va="top")

# Source (top, above the ingest DAG)
api = ["data.cityofnewyork.us · dataset erm2-nwe9", r"one day per run · \$limit 2000 + \$offset", "X-App-Token header · retry 429/5xx"]
box(68, 99, 36, h(3), "NYC 311 SODA API (source)", api)

# MWAA container
box(32, 11, 74, 85, "Amazon MWAA  ·  civicflow  ·  mw1.micro", tone="blue")
ax.text(33.5, 91.6, "private subnets · outbound through the NAT gateway", fontsize=8, color=INK_2, va="top")

# Config column (left inside MWAA)
var = ["nyc311_config: bucket, SODA URL,", "  dataset, page size, timeout,", "  quality row limits", "nyc311_emr: app id, job role,", "  script, py-files, Spark conf"]
box(35, 88 - h(5), 31, h(5), "Variables (JSON)", var)
con = ["nyc311_soda (HTTP): app token", "  in extra.headers.X-App-Token", "aws_default: execution role", "Pools: socrata_pool 2, emr_pool 1"]
box(35, 62 - h(4), 31, h(4), "Connections and pools", con)
trg = ["run_spark defers; the triggerer", "  polls GetJobRun every 30 s", "  (1 h limit), no worker slot", "on_failure_callback logs", "  NYC311_ALERT", "Task logs → CloudWatch Logs"]
box(35, 14, 31, h(6), "Triggerer and alerts", trg)

# DAG column (right inside MWAA)
ing = ["daily 00:00 America/New_York", "wait_for_source_publish: sensor,", "  reschedule, 30 min, up to 48 h", "ingest: socrata_pool, 3 retries,", "  backoff, 30 min limit"]
box(71, 88 - h(5), 32, h(5), "nyc311_ingest", ing, tone="blue")
trn = ["schedule = [raw_311]", "resolve_dates → build_jobs", "run_spark: mapped per date,", "  deferrable, emr_pool", "publish_metrics (EMR job ids)"]
box(71, 62 - h(5), 32, h(5), "nyc311_transform", trn, tone="blue")
qua = ["schedule = [daily_311_metrics]", "per date: run_quality_checks", "  (7 checks, pyarrow)", "  → publish _READY.json", "fail: NYC311_ALERT, no publish"]
box(71, 15, 32, h(5), "nyc311_quality", qua, tone="blue")

ingest_bottom = 88 - h(5)
transform_top, transform_bottom = 62, 62 - h(5)
quality_top = 15 + h(5)
arrow((87, ingest_bottom), (87, transform_top), "Asset raw_311", color=BLUE, offset=(0, -1.3))
arrow((87, transform_bottom), (87, quality_top), "Asset daily_311_metrics", color=BLUE, offset=(0, -1.3))
arrow((86, 99), (86, 88), "HTTPS (GET, paged)", color=INK_2, offset=(0, -1.3))

# EMR Serverless
emr = ["application civicflow-spark", "emr-spark-8.0.0 (Spark 4.0.2)", "ARM64 · auto-stop 15 min idle", "max 8 vCPU / 32 GB", "one job per date, 60 min limit", "reads raw, writes curated + gold", "run_spark → StartJobRun"]
box(111, 40, 28, h(7), "EMR Serverless", emr, tone="orange")

# Artifacts bucket (top right)
art = ["civicflow-artifacts-<acct>", "dags/ (DAGs + common/)", "requirements.txt (versioned)", "spark/transform.py, aggregate.zip"]
box(111, 99, 28, h(4), "S3 artifacts bucket", art)

# S3 data bucket
data = [
    "civicflow-data-<acct>/nyc311/", "",
    "raw/dt=D/records.json", "  NDJSON, overwritten per day", "",
    "curated/created_date=D/", "  Parquet, dynamic overwrite", "",
    "gold/<table>/created_date=D/", "  complaints by type, agency,", "  borough; resolution by type,",
    "  agency; status mix; top 5 per", "  borough; daily_volume_trend", "",
    "published/created_date=D/", "  _READY.json", "",
    "logs/ (EMR job logs)",
]
box(144, 14, 24, h(len(data)) + 2, "S3 data bucket", data, tone="aqua", line_size=7.8)

# IAM roles
iam = [
    "civicflow-mwaa-execution-role", "  (assumed by MWAA)", "  raw/*: read, write", "  curated/*, gold/*: read",
    "  published/*: read, write, delete", "  EMR StartJobRun, GetJobRun,", "    CancelJobRun; PassRole",
    "  CloudWatch logs, SQS, metrics", "",
    "civicflow-emr-execution-role", "  (assumed by EMR jobs)", "  spark/* in artifacts: read",
    "  raw/*: read", "  curated/*, gold/*: write", "  logs/*: write",
]
box(2, 14, 27, h(len(iam)), "IAM roles", iam, tone="violet", line_size=7.6)

# Flows to the right
arrow((103, 71), (144, 71), "PutObject raw/dt=D", color=AQUA, label_at=0.5, offset=(0, 0.7))
arrow((103, 50), (111, 50), color=ORANGE)
arrow((139, 55), (144, 55), color=ORANGE)
arrow((103, 25), (144, 25), "read day D, write _READY.json", color=AQUA, label_at=0.5, offset=(0, 0.7))
arrow((111, 104), (106, 96), color=INK_2, dashed=True)
ax.text(140.5, 106, "MWAA syncs dags/\nand requirements", fontsize=7, color=INK_2, ha="left", va="center")
arrow((125, 99), (125, 40 + h(7)), color=INK_2, dashed=True)
ax.text(126, 92, "EMR reads\nspark/ code", fontsize=7, color=INK_2, va="top")

foot = [
    "Asset events carry the dates: raw_311 → {partition_date, record_count}; daily_311_metrics → {partition_dates, emr_job_run_ids}.",
    "Backfill: scheduler-managed POST /backfills on nyc311_ingest (max_active_runs 2, reprocess_behavior completed); EMR stays one job at a time via emr_pool.",
    "Every read and write is keyed to the New York day D and every write overwrites its D partition, so scheduled runs and backfills give the same result.",
]
for i, line in enumerate(foot):
    ax.text(2, 8 - i * 3.0, line, fontsize=8, color=INK_2, va="top")

OUT.parent.mkdir(parents=True, exist_ok=True)
fig.savefig(OUT, facecolor="white", bbox_inches="tight")
print(f"Wrote {OUT}")
