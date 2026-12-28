# Phase 9 — Static Dashboard

**Project:** CivicFlow
**Status:** Completed
**AWS Region:** us-east-1

## 1. Implementation

`scripts/build_dashboard.py` reads the gold tables and the quality markers for a date range from S3. It writes 5 PNG charts and one self-contained HTML page to `docs/dashboard/`. It only reads S3; nothing in the pipeline changes.

```bash
export AWS_PROFILE=civicflow
uv run python scripts/build_dashboard.py --from 2024-01-01 --to 2024-01-31
open docs/dashboard/index.html
```

| Output | Source | What it shows |
|---|---|---|
| Headline tiles | `daily_volume_trend`, `status_mix`, markers | Total requests, days, average per day, busiest day, closed share, days published by the quality gate |
| `daily.png` | `daily_volume_trend` | Requests per day (bars) and the 7-day rolling average (line) |
| `types.png` | `complaints_by_type` | Top 10 complaint types over the range |
| `boroughs.png` | `complaints_by_borough` | Requests by borough |
| `status.png` | `status_mix` | Closed, open and unknown requests by borough |
| `resolution.png` | `resolution_by_agency` | Median and 90th-percentile hours to close, per agency, for one day |
| Per-day table | `daily_volume_trend`, markers | Count, rolling average, days in window, quality result, flagged rows |

The HTML embeds the PNGs, so `index.html` can be opened or sent as a single file. The README uses the PNGs directly.

## 2. Engineering Challenges and Bottlenecks

### CH-01 — Which gold metrics can be added up across days

Counts (by type, by borough, the status mix) add up across days. Medians and 90th percentiles do not: the median of a month is not the average of the daily medians. The resolution chart therefore shows one day, the last day in the range with data, and says so in its title.

### CH-02 — Old days look almost fully closed

`status_mix` records each request's status when its day was processed. January 2024 was processed in December 2026, so 99% of requests were already closed. The chart is correct, but it describes "status when processed", not "status at the end of the day". The page says this.

### CH-03 — Overlapping dots

Agencies with very few requests that day (EDC, DCWP) have a median equal to their 90th percentile, so only one dot shows. The footnote explains it rather than offsetting the dots, which would misplace them.

## 3. Engineering Decisions and Tradeoffs

| Decision | Alternative | Reason |
|---|---|---|
| Static HTML + PNG (matplotlib) | React app, Streamlit, QuickSight + Athena | Free, no new runtime or AWS resources, and the images go straight into the README (the user's choice) |
| Read gold from S3 directly | Athena or Glue tables | Gold is small (a month is a few MB); no extra infrastructure |
| Sum only additive metrics | Average the daily medians | Averaged medians are not medians; one honest day is better than a wrong month |
| Log scale for resolution hours | Linear | Hours range from under 1 (NYPD) to about 11,000 (DPR's 90th percentile) |
| Reference palette (blue, orange, aqua in fixed order) | Library defaults | Already checked for colour-blind safety; colours follow the series, not the rank |
| One label per ranking chart (the largest bar) | A number on every bar | The axis carries the values; one label marks the scale without clutter |
| A table on the page | Charts only | Gives exact numbers and an accessible view of the data |

## 4. Validation Results

| Check | Result |
|---|---|
| Total requests, January 2024 | 287,253, the same as the Phase 7 raw and curated totals |
| Days | 31 |
| Busiest day | 2024-01-18, 12,559 (Phase 7: 12,559) |
| Rolling average on 2024-01-31 | 9,069 (Phase 7 hand check: 9,069.00) |
| Average per day | 9,266 |
| Top complaint type | HEAT/HOT WATER, 51,325 |
| Largest borough | Brooklyn, 91,108 |
| Days published by the quality gate | 31 / 31 (2024-01-10 from the Phase 8 test; the other 30 from one manual `nyc311_quality` run on 2026-12-28, all 7 checks passed) |
| Visual check | Every chart opened and inspected: no clipped or overlapping labels; legends present on charts with two or more series |

## 5. Known Limitations and Next Steps

- **Quality markers:** January was loaded before `nyc311_quality` existed, so 30 days were checked afterwards with one manual run (`dates` parameter). All 31 days now have `_READY.json`. A day without a marker shows "Not checked" in the table.
- **Hover:** the charts are static images, so there is no hover or filtering; exact values are in the table.
- **Resolution chart:** it covers one day, not the whole range (CH-01).
- **Refreshing:** the dashboard is rebuilt by hand; it is not part of the Airflow pipeline.
- **Next:** Phase 10, the README, architecture diagram, runbook and final report.

## 6. Interview Preparation

1. Which gold metrics can be summed across days, and which cannot?
2. Why does the resolution chart show one day instead of the month?
3. Why use a log scale for resolution hours?
4. What does "status when processed" mean, and why does it make old data look closed?
5. Why read Parquet from S3 directly instead of using Athena?
6. How did you check that the dashboard numbers are correct?
7. Why a static dashboard instead of a BI tool for this project?
8. How would you make the dashboard refresh automatically after each run?
9. How would you show a true monthly median resolution time?
10. Why label only one bar in a ranking chart?
11. How does colour avoid misleading readers here?
12. What would you add for colour-blind or print readers?
13. Why does the page include a table as well as charts?
14. How would the dashboard use the quality markers if every day were checked?
15. What changes if the date range spans the gap between January 2024 and December 2026?

## Change Log

| What | Why |
|---|---|
| `scripts/build_dashboard.py` (new) | Builds the dashboard from gold in S3 |
| `docs/dashboard/` (new): `index.html`, 5 PNGs | Dashboard output, used by the README |
| `pyproject.toml`, `uv.lock`: matplotlib (dev) | Chart rendering |
