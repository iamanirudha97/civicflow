# Phase 7 — Controlled Backfill

**Project:** CivicFlow
**Status:** Completed
**AWS Region:** us-east-1

## 1. Implementation

Phase 7 backfilled January 2024 on MWAA with Airflow 3's scheduler-managed backfill. It then proved that a backfilled date matches the original output for that date. This covers the assignment's Part D.

```
POST /backfills (nyc311_ingest, 2024-01-01..2024-01-31)
  └─ 31 ingest runs, at most 2 at a time ──raw_311 x31──► nyc311_transform runs
                                                            └─ run_spark: one EMR job at a time (emr_pool)
```

### Backfill range and settings

| Setting | Value | Limits |
|---|---|---|
| Range | 2024-01-01 → 2024-01-31 (31 days) | — |
| Trigger | MWAA REST API `POST /backfills` (scheduler-managed) | — |
| Backfill `max_active_runs` | 2 | Ingest runs at once |
| `reprocess_behavior` | `completed` | Dates that already have a successful run are run again |
| `socrata_pool` | 2 slots, deferred not counted | Parallel SODA downloads |
| `emr_pool` | 1 slot, **deferred counted** | EMR jobs at once, including while the operator waits deferred |
| `nyc311_transform` `max_active_runs` | 32 | Transform runs at once; EMR work stays serial through `emr_pool` |
| Ingest retries | 3, exponential backoff | — |
| `run_spark` retries | 2, 5 min apart | — |

### Code and configuration changes

| File | Change |
|---|---|
| `dags/nyc311_transform.py` | `max_active_runs` 1 → 32 (see CH-01) |
| `scripts/mwaa_bootstrap.py` | Pools are created with `include_deferred`: `socrata_pool` off, `emr_pool` on |
| `mwaa/connections.md` | Pool table and CLI line show the deferred setting |
| `scripts/compare_partitions.py` (new) | `snapshot` and `compare` one date's raw, curated and 8 gold partitions, row by row |
| `.gitignore` | `evidence/` (downloaded partitions and run logs stay local) |

## 2. Engineering Challenges and Bottlenecks

### CH-01 — Most transform runs did not start during the backfill

The first January backfill produced 31 `raw_311` events but only 2 transform runs (01-01 and 01-02). With `max_active_runs=1`, the scheduler does not create a run for events that arrive while a run is active. Those events stay pending until a later run collects them. Raw had 31 days, but curated had 3.

**Fix:** set `max_active_runs=32`, so every event gets its own run. On the rerun, the first run had already collected the 30 stale pending events and processed all 30 dates. The other 29 runs then processed their own dates again (one run held 2 events). That made 60 EMR jobs for 31 days. The repeats were harmless because each job overwrites its partitions; they cost about $0.11 (see Validation).

### CH-02 — `emr_pool` did not hold its slot while deferred

`emr_pool` was created without `include_deferred`. A deferred `run_spark` waits in the triggerer, so it released its slot and the next EMR job could start. With 32 transform runs, that would have allowed several EMR jobs to rewrite the same rolling-trend dates at once. Setting `include_deferred=True` makes the slot stay taken until the EMR job finishes.

### CH-03 — The backfill took 159 minutes

Ingesting 31 days took about 3 minutes. The EMR jobs ran one at a time, about 2 to 2.5 minutes each including the cold start, so 60 jobs took most of the 159 minutes. This was the price of the one-job-at-a-time rule.

### CH-04 — The live schedule shares the pools

The scheduled run for 2026-12-26 finished ingest during the backfill. Its transform then waited for the single `emr_pool` slot until the backfill's jobs were done, about 20 minutes.

### CH-05 — A backfill over a scheduled date reuses the scheduled run

Backfilling 2026-12-26 with `reprocess_behavior=completed` did not create a `backfill__…` run. It cleared and re-ran the existing `scheduled__2026-12-27T05:00` run. The S3 file timestamps (23:11 and 23:13) confirm that the date was really rewritten. Run IDs are named by the end of the data interval, so the data for 2024-01-31 is in run `backfill__2024-02-01T05:00`.

## 3. Engineering Decisions and Tradeoffs

| Decision | Alternative | Reason |
|---|---|---|
| Scheduler-managed backfill via `POST /backfills` | `airflow dags backfill` / clearing runs | Required by Part D; the scheduler applies the same pools and retries as scheduled runs |
| Backfill `max_active_runs=2` = `socrata_pool` 2 | Higher | Two parallel downloads stay well under SODA limits with an app token |
| Transform `max_active_runs=32`, EMR serial via pool | `max_active_runs=1` | Stops events from being held; the pool still keeps EMR to one job at a time |
| `include_deferred=True` on `emr_pool` | Off | A deferred EMR wait must count as a running job |
| One EMR job at a time | Parallel jobs | Each job rewrites the trend for D..D+6; parallel jobs could overwrite each other's dates |
| January 2024 (31 days) | A full year | Covers Part D's example range; a year would take about 15 hours at one EMR job at a time |
| Row-by-row compare of every table | Spot check only | Stronger proof; spot-check values are listed as well |

## 4. Validation Results

| Check | Result |
|---|---|
| Airflow runs | 31/31 ingest runs succeeded; all 30 transform runs succeeded; 60 `run_spark` tasks succeeded, 0 retries, 0 failures |
| S3 coverage | 31 raw, 31 curated, 31 `daily_volume_trend` partitions for January 2024 |
| Raw vs curated | Equal on every day; 287,253 rows in total; 0 duplicate `unique_key` |
| Rolling 7-day average | Recomputed from curated counts for all 31 days: 31/31 match, and `days_in_window` is 1–6 for 01-01..01-06, then 7 |
| Idempotency, 2024-01-03 | Snapshot, re-backfill alone, then the full-month backfill: all 10 tables identical both times |
| Scheduled vs backfill, 2026-12-26 | Snapshot of the scheduled output, backfill of the same date: all 10 tables identical |

### Rolling average sample

| Date | Daily count | `rolling_avg_7d` | Days in window |
|---|---|---|---|
| 2024-01-01 | 7,269 | 7,269.00 | 1 |
| 2024-01-03 | 9,534 | 8,774.33 | 3 |
| 2024-01-07 | 6,707 | 8,644.14 | 7 |
| 2024-01-18 | 12,559 | 9,654.71 | 7 |
| 2024-01-31 | 9,444 | 9,069.00 | 7 |

### Proof: scheduled run vs backfill (2026-12-26)

| Table | Scheduled | Backfill | Identical |
|---|---|---|---|
| raw (NDJSON lines) | 8,602 | 8,602 | yes (byte for byte) |
| curated | 8,602 | 8,602 | yes |
| gold/complaints_by_type | 119 | 119 | yes |
| gold/complaints_by_agency | 13 | 13 | yes |
| gold/complaints_by_borough | 6 | 6 | yes |
| gold/resolution_by_type | 37 | 37 | yes |
| gold/resolution_by_agency | 7 | 7 | yes |
| gold/status_mix | 6 | 6 | yes |
| gold/top_complaints_by_borough | 27 | 27 | yes |
| gold/daily_volume_trend | 1 | 1 | yes |

Spot check, 2026-12-26: HEAT/HOT WATER 1,787, ILLEGAL PARKING 1,296, NOISE - RESIDENTIAL 1,059; Brooklyn 2,478, Queens 2,169. The values were the same in both outputs.

Spot check, 2024-01-03: ILLEGAL PARKING 1,468, HEAT/HOT WATER 1,327; Brooklyn 3,151. The values were the same before and after both backfills.

### Timings

| Run | Duration |
|---|---|
| Re-backfill of 2024-01-03 | 4.1 min |
| January ingest (31 days, 2 at a time) | ~3 min |
| January rerun, end to end | 159.2 min |
| Backfill of 2026-12-26 | 3.7 min |
| One EMR job, submit to finish | median 129 s, max 155 s |

### EMR cost (measured usage)

| Measure | Value |
|---|---|
| EMR jobs in Phase 7 | 66, all SUCCESS |
| Billed usage | 4.42 vCPU-h, 11.03 GB-h |
| Estimated cost | ~$0.24 (ARM rates of $0.042094 per vCPU-h and $0.004628 per GB-h, from an AWS blog; not checked against the current price list) |

The cost of MWAA and NAT depends on running time, not on the backfill. They cost the same with or without it.

## 5. Known Limitations and Next Steps

- **Shared pools:** the live schedule shares the pools with backfills, so a live transform can wait behind a backfill (CH-04). A separate backfill pool for ingest would not help EMR, because the one-job rule has to cover every writer.
- **Serial EMR jobs:** they make long ranges slow, about 15 hours for a year. Batching several dates per job would be faster but would complicate retries.
- **Stale pending events:** if `max_active_runs` is ever lower than the number of events in a backfill, events are held again. The DAG comment says to keep it at least as large as the largest backfill.
- **Gap before December 2026:** the trend for live dates only covers days that were loaded. For 2026-12-26, `days_in_window` is 1, because 12-20..12-25 were never ingested.
- **CloudWatch not verified:** task logs and the `NYC311_ALERT` line are not verified in CloudWatch yet. The developer role still lacks Logs read access.
- **Next:** Phase 8, a data-quality DAG on `daily_311_metrics` and a review of retries and failures.

## 6. Interview Preparation

1. What does Airflow 3's scheduler-managed backfill do differently from clearing old runs?
2. What does `reprocess_behavior` control, and why did you choose `completed`?
3. Which settings throttle the backfill, and what does each one limit?
4. Why were only 2 transform runs created for 31 asset events?
5. Where do asset events wait when a run cannot start, and how do they reach a run later?
6. Why can raising `max_active_runs` to 32 still keep EMR work serial?
7. What does `include_deferred` on a pool change, and what would have gone wrong without it?
8. Why must EMR jobs for different dates not run at the same time in this pipeline?
9. Why were 60 EMR jobs for 31 days harmless?
10. How do you prove a backfill is idempotent?
11. How did you prove that a backfill matches the scheduled run for the same date?
12. Why compare every row rather than just row counts?
13. What happens when you backfill a date that already has a scheduled run?
14. Why is the run for 2024-01-31's data named `backfill__2024-02-01…`?
15. How would you backfill a full year faster, and what would it cost in safety?
16. How do you keep a backfill from overwhelming the SODA API?
17. How does a backfill interact with the live schedule here?
18. What makes the rolling 7-day average correct no matter what order the days arrive in?
19. How did you check the rolling average independently of the pipeline?
20. Why do the first six days of January have fewer than 7 days in their window?
21. What would you change if the source API started returning revised records for old days?
22. How would you detect a backfilled day that silently has too few rows?
23. Where does the time go in a 159-minute backfill, and how would you shorten it?
24. What did the Phase 7 backfill cost, and which parts of the cost don't depend on it?
25. Why does a paused DAG block its backfill, and how do you guard against that?

## Change Log

| What | Why |
|---|---|
| `dags/nyc311_transform.py`: `max_active_runs` 1 → 32, with a comment | Pending asset events were held back during the backfill (CH-01) |
| `scripts/mwaa_bootstrap.py`: `include_deferred` per pool | `emr_pool` must count deferred EMR waits (CH-02) |
| `mwaa/connections.md`: pool table and CLI | Document the deferred setting |
| `scripts/compare_partitions.py` (new) | Snapshot and compare proof for Part D |
| `.gitignore`: `evidence/` | Keep downloaded data and run logs out of git |
| `reports/phase-06-emr-mwaa.md`: Change Log note | Phase 6 listed `max_active_runs=1` |
