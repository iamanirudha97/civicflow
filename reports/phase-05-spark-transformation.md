# Phase 5 — PySpark Transformation and Analytics

## 1. Implementation

Implemented and validated a Bronze–Silver–Gold data transformation pipeline using PySpark and Amazon S3.

**Technology stack:** PySpark 4.0.2, Python 3.12, Amazon S3, Hadoop S3A, Parquet and Snappy.

### Silver Layer (`spark/transform.py`)

- Defined an explicit schema selecting 12 of 44 source fields.
- Implemented mandatory field validation, timestamp conversion and coordinate validation.
- Standardized categorical fields and implemented defensive deduplication.
- Calculated resolution durations in fractional hours.
- Preserved data quality flags for invalid and missing values.
- Produced a 19-column curated dataset stored as date-partitioned, Snappy-compressed Parquet.

### Gold Layer (`spark/aggregate.py`)

Implemented eight query-ready analytical datasets:

| Dataset | Purpose |
|---|---|
| complaints_by_type | Daily complaint volume by category |
| complaints_by_agency | Daily agency workload |
| complaints_by_borough | Daily geographic distribution |
| resolution_by_type | Average, median and P90 resolution time |
| resolution_by_agency | Agency resolution statistics |
| status_mix | Closed, open and unknown complaint distribution |
| daily_volume_trend | Seven-day rolling complaint volume |
| top_complaints_by_borough | Daily top-five complaint categories |

All Gold datasets are partitioned by creation date.

## 2. Engineering Challenges

### CH-01 — Conflicting Duplicate Records

Records sharing the same complaint ID may contain different attribute values.

Using arbitrary key-based deduplication could discard meaningful record versions.

**Decision:** Remove exact duplicates and fail processing when conflicting complaint IDs remain. A reliable version-ordering field would be required to implement deterministic latest-record selection.

### CH-02 — Incomplete Source Data

Thirteen closed complaints lacked closure timestamps. Other records contained missing coordinates and optional descriptions.

**Decision:** Preserve valid complaint records, retain relevant data quality flags and exclude ineligible records only from affected metrics.

This separates record validity from analytical eligibility.

### CH-03 — Inconsistent Categorical Values

Bronze contained 115 distinct complaint types, while Silver and Gold contained 113.

Investigation identified capitalization inconsistencies in ELEVATOR and PLUMBING categories.

**Decision:** Normalize categorical values before aggregation. Existing transformation logic correctly consolidated these categories, preserving all 7,269 complaints. Only the validation expectation required correction.

### CH-04 — Skewed Resolution Durations

Resolution durations exhibited substantial variation, with a maximum of approximately 23,033 hours.

**Decision:** Retain non-negative durations without arbitrary outlier removal. Calculate average, median and P90 to provide complementary measures of resolution performance.

Extreme durations have not been independently verified against source records.

### CH-05 — Global Window Scalability

The citywide rolling-average calculation requires global chronological ordering, resulting in a single-partition window operation.

**Decision:** Aggregate individual complaints into daily counts before applying the window, reducing the number of records entering the global operation.

The global ordering requirement remains, and its performance at scale has not been benchmarked.

### CH-06 — Historical Rolling-Window Dependencies

Reprocessing historical date D can affect rolling averages from D through D+6.

**Decision:** Use a calendar-based range window and account for historical dependencies during cloud orchestration and backfilling.

Affected-window recomputation remains pending.

### CH-07 — Idempotent Partition Reprocessing

Historical backfills must replace existing analytical outputs without duplicating records or modifying unrelated partitions.

**Decision:** Use dynamic partition overwrite for Silver and Gold datasets.

Sequential overwrite and partition isolation were validated. Concurrent writes and empty partition replacement remain unresolved or untested.

### CH-08 — Mutable Historical Source Records

NYC 311 complaints can receive closure and status updates long after their creation date.

**Decision:** Preserve creation-date partitioning while recognizing that historical partitions require a refresh strategy.

The current pipeline represents complaint state at extraction time rather than a historical point-in-time snapshot.

## 3. Engineering Decisions and Tradeoffs

| Decision | Rationale and tradeoff |
|---|---|
| Explicit schema | Predictable field handling; requires schema maintenance. |
| String-first ingestion schema | Enables controlled type conversion and malformed-value detection. |
| FAILFAST JSON parsing | Prevents silent acceptance of malformed JSON; can fail an entire batch. |
| Tolerant field conversion | Preserves usable records while exposing invalid optional values. |
| Category normalization | Prevents fragmented analytical categories. |
| Conflict-aware deduplication | Protects record correctness at the cost of additional shuffle and validation work. |
| Data quality flags | Improves observability without unnecessary record deletion. |
| New York timezone | Aligns partitions with local reporting dates. |
| Separate timestamp and date columns | Preserves temporal precision while supporting partition pruning. |
| Parquet and Snappy | Supports efficient columnar analytical reads; compression alternatives were not benchmarked. |
| Date-based partitioning | Enables targeted reads and backfills; introduces potential small-file overhead. |
| Dynamic partition overwrite | Supports sequential idempotency but lacks transactional guarantees. |
| Approximate percentiles | Trades exact quantile computation for scalable approximation. |
| Calendar-range window | Maintains calendar-day semantics across missing dates. |
| Deterministic row_number ranking | Guarantees at most five results with reproducible tie-breaking. |
| Separate Gold datasets | Simplifies downstream queries but introduces multiple write dependencies. |

### Spark Execution Plan Analysis

| Optimization | Observed behavior |
|---|---|
| Column pruning | Parquet scans selected only required analytical columns. |
| Predicate pushdown | Resolution filters appeared in Parquet scan pushed filters. |
| Partition pruning | Date filters restricted relevant storage partitions. |
| Partial aggregation | Local aggregation occurred before shuffle exchanges. |
| Approximate quantile aggregation | Partial quantile summaries were merged during final aggregation. |
| WindowGroupLimit | Partial and final ranking limits reduced unnecessary ranking candidates. |
| Vectorized reads | Applicable Parquet scans reported batched execution. |

Execution plans were inspected, but runtime improvements, shuffle reductions and scan-byte savings were not quantitatively benchmarked.

## 4. Validation Results

Validated the January 1, 2024 daily partition.

| Metric | Result |
|---|---:|
| Bronze records | 7,269 |
| Silver records | 7,269 |
| Unique complaint IDs | 7,269 |
| Missing complaint IDs | 0 |
| Unexpected complaint IDs | 0 |
| Duplicate complaint IDs | 0 |
| Valid resolution durations | 7,225 |
| Closed complaints | 7,238 |
| Open-category complaints | 31 |
| Closed complaints without closure dates | 13 |
| Gold datasets | 8 |
| Gold aggregate rows | 288 |

### Validation Checks

| Check | Result |
|---|---|
| Bronze-to-Silver bidirectional anti-joins | Passed |
| Silver data quality constraints | Passed |
| Silver-to-Gold metric reconciliation | Passed |
| Bidirectional Gold equality using exceptAll | Passed for all eight datasets |
| Resolution statistic constraints | Passed |
| Rolling-window validation | Passed |
| Ranking constraints | Passed |
| Silver write idempotency | Passed |
| Representative Gold write idempotency | Confirmed* |
| Silver and Gold partition isolation | Passed |

*Gold idempotency was confirmed during development without retaining the numerical comparison output.

Synthetic datasets were used to validate malformed fields, conflicting duplicates, resolution calculations, approximate percentiles, calendar-window behavior and deterministic rankings.

### Storage Efficiency

| Layer | Approximate size |
|---|---:|
| Bronze | 9.08 MiB |
| Silver | 345.2 KiB |
| Gold | 16.45 KiB at initial write |

- Bronze-to-Silver storage reduction: 96.29%.
- Bronze-to-Gold storage reduction: 99.82%.

These reductions reflect field selection, columnar storage, compression and aggregation rather than compression alone.

## 5. Known Limitations and Next Steps

- Only one real daily partition has undergone complete transformation validation.
- Historical record refresh and rolling-window recomputation remain pending.
- Missing calendar dates are not automatically treated as zero-volume days.
- Dynamic overwrite does not automatically remove stale partitions when incoming results are empty.
- Concurrent writes and atomic publication across Gold datasets remain untested.
- Empty Bronze objects observed for later dates require investigation.
- Small-file accumulation and compaction requirements must be evaluated after backfilling.
- Large-scale Spark performance, shuffle behavior and resource utilization remain unbenchmarked.
- Rejected mandatory records lack dedicated quarantine storage.
- Interactive validation should be converted into repeatable automated tests.
- Distributed cloud execution and dependency compatibility remain to be validated.

**Phase outcome:** Local PySpark transformation and analytical processing successfully implemented and validated for the tested partition.

**Next phase:** EMR Serverless integration and Airflow-based transformation orchestration.

## 6. Interview Preparation

### Spark Architecture and Performance

1. Explain Spark architecture, lazy evaluation, transformations and actions.
2. What is the difference between narrow and wide transformations? Which CivicFlow operations trigger shuffles?
3. How does Spark execute partial and final aggregations?
4. Explain column pruning, predicate pushdown and partition pruning.
5. How do you interpret Spark physical execution plans, particularly Exchange, HashAggregate and Window operators?
6. How does Adaptive Query Execution optimize distributed processing?

### Data Quality and Transformation

7. Why use explicit schemas instead of schema inference?
8. Why combine FAILFAST parsing with tolerant field-level type conversion?
9. How do you distinguish exact duplicates from conflicting duplicates?
10. Why is arbitrary key-based deduplication dangerous?
11. Why did complaint categories decrease from 115 to 113? How did you verify record preservation?
12. How did you handle missing closure timestamps, invalid coordinates and extreme resolution durations?
13. Why separate the creation timestamp from the partition date?

### Aggregations and Window Functions

14. Why use approximate percentiles? What does the accuracy parameter control?
15. Why can't global percentiles be calculated by averaging partition percentiles?
16. What is the difference between rowsBetween and rangeBetween?
17. Why does a global Spark window require single-partition processing? How did CivicFlow reduce its impact?
18. Compare row_number, rank and dense_rank. Why was row_number selected?
19. How would you recompute rolling averages after updating a historical partition?

### Storage and Reliability

20. Why use Parquet and Snappy instead of JSON for analytical storage?
21. What is the difference between Spark execution partitions and storage partitions?
22. How does dynamic partition overwrite work? What happens when the incoming DataFrame is empty?
23. What is idempotency, and how did you validate it?
24. How would you handle concurrent writes to the same S3 partition?
25. How would you address the small-file problem after historical backfilling?
26. When would you introduce a transactional table format such as Delta Lake or Apache Iceberg?

### Validation and System Design

27. Why are matching record counts insufficient to establish data correctness?
28. How do left anti-joins and bidirectional exceptAll comparisons differ?
29. How would you recover if four Gold datasets succeeded but the fifth failed?
30. How would you handle late updates to historical NYC 311 complaints?
31. How would you scale and benchmark this pipeline for 10 million or 100 million records?
32. How would you automate data quality validation and prevent invalid outputs from reaching downstream consumers?