# CivicFlow — Phase 4: Raw Data Ingestion

**Date:** November 30, 2026  
**Status:** In progress — 67% completed  
**Objective:** Implement a reliable, reusable and idempotent daily ingestion pipeline from the NYC 311 Socrata API to Amazon S3.

## 1. Implementation Summary

Implemented and verified a standalone Python ingestion pipeline responsible for:

- Dynamic daily extraction windows.
- Source-side record count aggregation.
- Paginated API extraction.
- Record-level data validation.
- NDJSON serialization.
- Date-partitioned S3 storage.
- Idempotent uploads.
- Metadata generation for future Airflow integration.

The ingestion logic is independent of Airflow and can be executed directly using Python.

## 2. Module Architecture

| Module | Responsibility |
|---|---|
| socrata.py | API extraction and source count aggregation |
| storage.py | NDJSON serialization and S3 uploads |
| validation.py | Record count, identifier and timestamp validation |
| ingestion.py | End-to-end workflow coordination |

Execution flow:

Source count → Paginated extraction → Validation → Serialization → S3 upload → Metadata return.

## 3. Engineering Decisions

### ED-01: Decouple ingestion logic from orchestration

Implemented ingestion as reusable Python functions instead of embedding business logic directly inside Airflow DAGs.

**Rationale:** Independent testing, portability, separation of concerns and easier debugging.

**Trade-off:** Additional modules and interfaces must be maintained.

### ED-02: Boto3 client instead of resource interface

Used the low-level Boto3 S3 client.

**Rationale:** Explicit API operations, predictable behavior and direct control over request parameters.

**Alternative:** Boto3 resource interface, which provides higher-level object-oriented abstractions.

### ED-03: Temporary AWS credentials through SSO

Used AWS IAM Identity Center for local authentication instead of permanent access keys.

**Rationale:** Reduce credential exposure and avoid storing long-lived AWS secrets.

**Trade-off:** Temporary sessions expire and require authentication renewal.

### ED-04: NDJSON for raw storage

Selected newline-delimited JSON instead of conventional JSON arrays or Parquet.

**Rationale:**
- Independent JSON records.
- Compatibility with Spark's default JSON reader.
- Supports splitting sufficiently large uncompressed files for parallel processing.
- Preserves source record structure without requiring a predefined schema.

**Alternatives:**
- JSON arrays: Convenient for conventional application APIs but less suitable for splitting individual large files using Spark's standard JSON reader.
- Parquet: More efficient for analytical workloads but introduces schema and type decisions during ingestion.

**Trade-off:** NDJSON is verbose compared with columnar formats.

No comparative performance benchmark was conducted.

### ED-05: Preserve source fields and values

Raw ingestion performs serialization without business-level transformations.

**Rationale:** Maintain source fidelity and separate ingestion from analytical transformations.

Type casting, normalization and analytical transformations are deferred to PySpark.

### ED-06: One object per daily partition

Each extraction window is stored at:

`nyc311/raw/dt=YYYY-MM-DD/records.json`

**Rationale:** Simplifies historical backfills, retries, partition management and downstream processing.

**Trade-off:** A single daily object may become unsuitable if ingestion volumes increase substantially.

The `.json` extension is retained while the actual contents use NDJSON.

### ED-07: UTF-8 encoding

Serialized records are encoded into UTF-8 bytes.

**Rationale:** Preserve Unicode characters and provide a consistent storage representation.

### ED-08: Uncompressed raw storage

Compression was deferred.

**Rationale:** Simplify development, inspection and downstream processing.

**Trade-off:** Higher storage and network consumption.

### ED-09: In-memory processing

The daily dataset is extracted, validated and serialized in memory.

**Rationale:** Current daily volumes are manageable, and this approach minimizes implementation complexity.

**Trade-off:** Memory consumption increases with dataset size. Larger workloads may require streaming serialization, chunking or multipart uploads.

### ED-10: Dependency injection

The S3 client is supplied to storage and ingestion functions rather than created internally.

**Rationale:** Decouple authentication from business logic and support local SSO, Airflow connections, MWAA execution roles and mocked clients.

### ED-11: Date-based partitioning

Raw data is partitioned by the source record creation date.

**Rationale:** Align storage with daily extraction windows and historical backfills. Enable selective downstream reads.

### ED-12: Deterministic object keys and overwrite semantics

Repeated ingestion for the same date targets the same S3 object.

**Rationale:** Prevent duplicate files during retries and reruns.

**Alternatives:** Append-only storage, skip-existing behavior and versioned snapshots.

**Trade-off:** Previous raw snapshots are replaced. Concurrent writes follow last-writer-wins behavior.

Storage is idempotent for identical inputs, but the mutable source prevents guaranteed reproducibility across extraction runs.

### ED-13: Aggregation pushdown

Used Socrata's `COUNT(*)` query to obtain the expected record count.

**Rationale:** Perform aggregation at the source rather than transferring records solely to calculate their count.

**Trade-off:** The count and extraction requests are independent and do not provide snapshot consistency.

### ED-14: Hash-based duplicate detection

Used a Python set to track encountered unique identifiers.

**Complexity:**
- Average time: O(n).
- Additional space: O(n).

**Alternative:** List-based membership checks, which require O(n²) comparisons in the worst case across the dataset.

### ED-15: Fail-fast validation

Validation raises exceptions when encountering:

- Record count mismatches.
- Missing identifiers.
- Duplicate identifiers.
- Missing or malformed creation timestamps.
- Records outside the extraction window.

**Rationale:** Prevent invalid batches from overwriting previously valid raw partitions.

**Trade-off:** Validation stops at the first error rather than producing a comprehensive quality report.

### ED-16: Half-open extraction windows

Used inclusive start timestamps and exclusive end timestamps.

`start <= created_date < end`

**Rationale:** Prevent overlapping daily extraction windows and duplicate midnight records.

The implementation uses timezone-naive timestamps consistent with the current source query convention.

### ED-17: Metadata-only return values

The ingestion function returns:

- Partition date.
- Record count.
- Bucket name.
- Object key.

**Rationale:** Prepare for Airflow XCom communication without transferring entire datasets through orchestration infrastructure.

### ED-18: Single ingestion task architecture

The planned Airflow implementation will execute extraction, validation and storage within a single ingestion task.

**Rationale:** Avoid intermediate storage and large inter-task data transfers.

**Trade-off:** A failure during upload may require repeating the entire extraction workflow.

Airflow execution remains pending.

### ED-19: Metadata and content verification

Used S3 metadata retrieval to confirm object existence, size and content type. Downloaded the initial partition to verify record counts and record-level equality.

**Trade-off:** Full content verification introduces additional network and processing overhead. It is currently a development validation procedure rather than a mandatory production operation.

### ED-20: Retry strategy

Selected Airflow task-level retries as the initial automated recovery mechanism.

Request-level retries, exponential backoff and jitter were considered as potential improvements.

**Trade-off:** Task-level retries may repeat successful operations preceding a failure.

Automatic retries have not yet been implemented.

## 4. Challenges Encountered

### CH-01: Transient Socrata HTTP 500 error

**Problem:** The source count query returned HTTP 500 despite previously succeeding.

**Impact:** The expected record count could not be assigned, causing a subsequent NameError during validation.

**Investigation:** The paginated extraction continued to work and retrieved 7,269 records. This indicated that the failure was specific to the failed request rather than a complete source outage.

**Resolution:** Retried the count request without modifying the implementation. The request succeeded and validation completed.

**Root cause:** Likely a transient server-side failure. The exact internal cause remains unconfirmed.

**Lesson:** External dependencies can fail independently of application correctness. Pipelines require bounded retries and appropriate failure handling.

### CH-02: Python module import failure

**Problem:** Python initially failed to import the newly added `fetch_record_count()` function.

**Impact:** The function was unavailable, resulting in cascading NameError exceptions.

**Resolution:** Restarted the Python interactive session and successfully imported the function.

**Lesson:** Long-running Python processes may retain previously imported module definitions. Restarting or explicitly reloading modules may be necessary during interactive development.

### CH-03: Interactive shell syntax errors

**Problem:** Multiple Python statements were accidentally concatenated during copy-paste.

**Resolution:** Reset the interactive prompt and executed statements independently.

**Impact:** No ingestion data was lost, and no implementation changes were required.

### CH-04: Local Airflow environment constraint

**Problem:** The temporary development laptop has limited available memory for a Docker-based Airflow environment.

**Decision:** Postponed Airflow setup until the primary development laptop becomes available.

**Resolution:** Continued implementing and testing Airflow-independent ingestion logic.

**Status:** DAG execution remains pending.

## 5. Actual Ingestion Results

| Partition | Records | Size in bytes |
|---|---:|---:|
| 2024-01-01 | 7,269 | 9,518,556 |
| 2024-01-02 | 9,520 | 12,427,879 |
| Total | 16,789 | 21,946,435 |

Total raw storage: approximately 21.95 MB.

Both daily objects were confirmed to exist in S3.

## 6. Validation Results

| Test | Result |
|---|---|
| NDJSON serialization | Passed |
| Empty serialization input | Passed |
| AWS S3 connectivity | Passed |
| S3 object upload | Passed |
| Initial partition record count reconciliation | Passed |
| Initial partition record-level equality | Passed |
| Repeated upload to deterministic key | Passed |
| Duplicate object prevention | Passed |
| Valid records accepted | Passed |
| Record count mismatch rejected | Passed |
| Duplicate identifiers rejected | Passed |
| Missing identifiers rejected | Passed |
| Out-of-window records rejected | Passed |
| Malformed timestamps rejected | Passed |
| Dynamic daily extraction windows | Passed |
| Standalone end-to-end ingestion | Passed |

Testing was performed manually during development. No automated test suite or performance benchmark was conducted.

## 7. Known Limitations

- Offset pagination does not guarantee consistency against concurrent source changes.
- Source count and extraction queries do not share a transactional snapshot.
- Raw storage overwrites previous snapshots.
- Processing is performed entirely in memory.
- Validation stops at the first failure.
- Full source schema validation is not implemented.
- Empty datasets pass validation when the expected count is zero and currently produce zero-byte objects.
- Automatic HTTP retries are not implemented.
- Concurrent writes to the same partition are not explicitly coordinated.
- Airflow scheduling, connections, retries and Asset events remain unverified.

## 8. Interview Preparation Questions

1. Why did you select NDJSON instead of JSON arrays or Parquet?
2. How does NDJSON support parallel processing in Spark?
3. How does your ingestion pipeline prevent duplicate data during retries?
4. Is your pipeline strictly idempotent when the source is mutable?
5. Why did you use a Python set for duplicate detection?
6. How do you validate extraction completeness?
7. What happens when the source count query fails?
8. What is the difference between request-level and task-level retries?
9. Why should large datasets not be passed through Airflow XCom?
10. Why did you choose a single ingestion task instead of multiple tasks?
11. How would you redesign ingestion if daily volumes increased by 100 times?
12. How do you prevent overlapping daily partitions?
13. What happens when two ingestion runs write to the same partition?
14. How would you preserve historical raw snapshots?
15. How does dependency injection improve portability and testability?

## 9. Remaining Work

- Complete Phase 3 local Airflow setup.
- Implement the ingestion DAG.
- Configure AWS and Socrata connections.
- Configure daily scheduling and data intervals.
- Implement automatic retries and retry delays.
- Publish Airflow Asset events.
- Verify DAG execution and failure recovery.
- Finalize the Phase 4 engineering report.

**Phase completion: 6 of 9 roadmap steps — 67%.**
</Writing