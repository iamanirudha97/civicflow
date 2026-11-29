# CivicFlow — Phase 1: Project Setup and API Extraction

## Objective
Build and validate a reusable daily extraction function for NYC 311 service requests before introducing AWS and Airflow.

## What we implemented
- Initialized a Python 3.11 project using uv and installed requests and python-dotenv.
- Created directories for Airflow DAGs, Spark transformations, Terraform infrastructure, MWAA configuration and documentation.
- Explored the NYC 311 Socrata REST API (`erm2-nwe9`) using SoQL filters, counts, ordering and pagination.
- Configured a Socrata App Token through a local `.env` file.
- Implemented `fetch_records()` in `dags/common/socrata.py` and validated a full day of records.

## Engineering decisions

| Decision | Reason |
|---|---|
| Python 3.11 and uv | Familiar tooling, isolated environment and reproducible dependencies through `uv.lock`. |
| `uv --env-file .env` | Loads credentials outside application code; `load_dotenv()` is unnecessary for these local runs. |
| Separate extraction module | Allows Airflow DAGs to reuse API logic without embedding HTTP implementation details. |
| Offset pagination | Simple implementation and manageable daily data volume. |
| Page size: 2,000 | Exercises multiple pages without excessive requests; not a benchmarked optimum. |
| Order by `created_date ASC, unique_key ASC` | Timestamp ordering alone cannot distinguish records with identical timestamps. The unique key breaks ties. |
| 60-second request timeout | Prevents indefinite connection or read inactivity; not a total execution deadline. |
| Daily extraction window | Aligns with planned daily scheduling, S3 partitions and granular backfills. |
| Half-open date range (`>= start`, `< end`) | Avoids overlapping midnight boundaries between consecutive days. |
| Retrieve complete records | Preserves source fields for downstream transformations. |
| Independent source count | Helps detect extraction count discrepancies without downloading the entire dataset again. |

## Problems encountered
- Sorting by `unique_key` alone timed out after 60 seconds in an initial experiment.
- Composite ordering with an App Token returned five records in 0.34 seconds. The improvement cannot be attributed solely to the token or ordering because multiple conditions changed.
- Multiple records shared identical creation timestamps, confirming the need for a tie-breaker.

## Observed results
Extraction date: January 1, 2024.

| Metric | Result |
|---|---:|
| Source count | 7,269 |
| Extracted records | 7,269 |
| API pages | 4 |
| Page sizes | 2,000 / 2,000 / 2,000 / 1,269 |
| Extraction time (one run) | 8.98 seconds |
| Throughput (one run) | 809.5 records/sec |
| Unique keys | 7,269 |
| Duplicate keys | 0 |
| Missing keys | 0 |
| Invalid dates | 0 |
| Correct ordering | True |
| Count reconciliation | Passed |

## Limitations and deferred work
- Offset pagination can skip or repeat records when the source changes between requests.
- Matching counts and unique keys do not prove snapshot-level completeness.
- All extracted records are held in memory.
- Retries, backoff, production logging and orchestration are deferred.
- The source is mutable; historical extraction does not reconstruct historical snapshots.
- Validation was performed for one day only. Page size and timeout are initial choices, not optimized settings.

## Status and next step
Phase 1 implementation and local validation completed. Git commit and push pending. Next: provision AWS infrastructure using Terraform.
