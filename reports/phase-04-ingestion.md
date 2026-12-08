# CivicFlow — Phase 4: Ingestion Pipeline

## 1. Objective

Implement a reliable, repeatable and orchestrated ingestion pipeline that extracts NYC 311 service request records from the Socrata Open Data API, validates the extracted records, and stores daily raw data partitions in Amazon S3.

The ingestion pipeline must support:

- Daily scheduled execution.
- Historical backfilling and reprocessing.
- Deterministic partitioning.
- Idempotent storage operations.
- Data quality validation.
- Runtime configuration management.
- Automatic retries and exponential backoff.
- Concurrency management.
- Asset-based downstream orchestration.

## 2. Implementation Status

**Functional implementation:** Complete  
**Local integration testing:** Complete  
**Cloud deployment:** Deferred to Phase 6  
**Documentation and version control:** Finalizing

## 3. Technology Stack

| Technology | Responsibility |
|---|---|
| Python 3.12 | Ingestion implementation |
| Apache Airflow 3.3.1 | Workflow orchestration |
| Socrata Open Data API | Source data |
| Requests | HTTP communication |
| Boto3 | AWS SDK |
| Amazon S3 | Raw data storage |
| Airflow Amazon Provider | AWS integration |
| PostgreSQL | Airflow metadata storage |
| Redis | Celery message broker |
| CeleryExecutor | Distributed task execution |
| Docker Compose | Local Airflow environment |
| AWS IAM Identity Center | Local AWS authentication |
| Terraform | Infrastructure provisioning |
| uv | Local Python dependency management |

## 4. Pipeline Architecture

```text
                 Airflow Scheduler
                        |
                        v
                 nyc311_ingest DAG
                        |
                        v
                   ingest task
                        |
          +-------------+-------------+
          |                           |
          v                           v
   Airflow Connections         Airflow Variables
   - Socrata credentials       - Page size
   - AWS authentication        - Request timeout
                               - S3 bucket
          |                           |
          +-------------+-------------+
                        |
                        v
               ingest_daily_records()
                        |
                        v
               Fetch expected count
                        |
                        v
               Paginated extraction
                        |
                        v
                 Data validation
                        |
                        v
                NDJSON serialization
                        |
                        v
                  Amazon S3
                        |
                        v
                raw_311 Asset event
                        |
                        v
             Future transformation DAG
```

The orchestration layer manages scheduling, configuration, execution policies and downstream notifications. The underlying Python modules implement ingestion independently of Airflow.

This separation enables standalone testing and reduces coupling between ingestion logic and the orchestration framework.

## 5. Source Code Organization

```text
civicflow/
├── dags/
│   ├── common/
│   │   ├── __init__.py
│   │   ├── socrata.py
│   │   ├── validation.py
│   │   ├── storage.py
│   │   └── ingestion.py
│   └── nyc311_ingest.py
├── infra/
│   └── terraform/
├── spark/
├── mwaa/
├── reports/
│   └── phase-04-ingestion.md
├── docker-compose.yaml
├── pyproject.toml
└── uv.lock
```

### Module Responsibilities

| Module | Responsibility |
|---|---|
| `socrata.py` | API communication, record counts and pagination |
| `validation.py` | Record-level and partition-level validation |
| `storage.py` | NDJSON serialization and S3 uploads |
| `ingestion.py` | Coordinates extraction, validation and storage |
| `nyc311_ingest.py` | Airflow orchestration and execution policies |

## 6. Engineering Decisions

### ED-01 — Use Boto3 for AWS Integration

**Decision:** Use the Boto3 S3 client for raw object storage operations.

**Rationale:**

- Direct access to S3 operations.
- Explicit control over object keys and content metadata.
- Compatibility with AWS credential provider chains.
- Integration with Airflow's S3Hook.

**Alternative:** Use Airflow's S3Hook directly throughout the storage module.

**Tradeoff:** Direct Boto3 usage requires explicit client management but keeps the storage module independent of Airflow.

### ED-02 — Dependency Injection for S3 Clients

**Decision:** Pass the S3 client into ingestion and storage functions.

```python
ingest_daily_records(
    partition_date=partition_date,
    app_token=app_token,
    s3_client=s3_client,
    bucket_name=bucket_name,
)
```

**Rationale:**

- Avoid hardcoded AWS authentication configuration.
- Support standalone and Airflow-based execution.
- Enable future mocked integration tests.
- Allow different credential providers across environments.

Locally, the client uses AWS IAM Identity Center credentials. Within Airflow, it is obtained through S3Hook. In MWAA, the intended authentication mechanism is an execution role.

### ED-03 — Preserve Raw Source Records

**Decision:** Store extracted records without business-level transformations.

**Rationale:**

- Preserve source fidelity.
- Support debugging and reprocessing.
- Separate ingestion from transformation responsibilities.
- Avoid prematurely applying analytical assumptions.

Schema normalization, deduplication policies, type conversions and analytical transformations belong to the curated processing layer.

### ED-04 — Use NDJSON for Raw Storage

**Decision:** Serialize records as newline-delimited JSON.

```text
{"unique_key":"1001","status":"Closed"}
{"unique_key":"1002","status":"Open"}
{"unique_key":"1003","status":"Closed"}
```

Each line represents an independent JSON record.

**Alternatives considered:**

- JSON arrays.
- CSV.
- Apache Parquet.

**Rationale:**

- Supports record-oriented parsing.
- Preserves heterogeneous JSON structures.
- Compatible with Spark's standard JSON reader.
- Supports parallel reading of suitable uncompressed files.
- Human-readable during debugging.

**Tradeoffs:**

- Repeated field names increase storage consumption.
- Less efficient analytical scanning than columnar formats.
- No explicit embedded schema.
- Current implementation does not compress raw files.

Parquet will be used for curated and analytical datasets.

No controlled performance benchmark comparing JSON arrays and NDJSON was conducted.

### ED-05 — Daily S3 Partitioning

**Decision:** Organize raw records using daily partition prefixes.

```text
nyc311/raw/dt=2024-01-01/records.json
nyc311/raw/dt=2024-01-02/records.json
```

**Rationale:**

- Align storage boundaries with daily ingestion windows.
- Simplify historical reprocessing.
- Restrict downstream processing to relevant partitions.
- Enable deterministic object locations.

S3 prefixes are logical key structures rather than physical filesystem directories.

### ED-06 — Deterministic Object Keys

**Decision:** Generate object keys exclusively from the partition date.

```python
object_key = (
    f"nyc311/raw/dt={partition_date}/records.json"
)
```

**Rationale:** Reprocessing a partition should update its existing logical object rather than accumulate duplicate files.

**Alternative:** Generate unique object keys for every execution.

**Tradeoff:** Unique execution-specific keys preserve historical snapshots but require additional manifest management, version selection and duplicate prevention.

The current approach prioritizes repeatable partition processing over immutable historical snapshots.

### ED-07 — Idempotent S3 Writes

**Decision:** Use `put_object()` with a deterministic object key.

Repeated successful executions targeting the same partition overwrite its current object.

**Benefits:**

- Prevent duplicate file accumulation.
- Simplify retries.
- Support historical corrections.
- Provide predictable downstream object locations.

**Limitations:**

- Historical source changes can modify the partition.
- Concurrent writers can produce last-writer-wins behavior.
- Idempotency does not imply immutability or exactly-once execution.

### ED-08 — One Raw Object per Daily Partition

**Decision:** Store each daily extraction as one NDJSON object.

**Rationale:** Observed daily data volumes are manageable for the current implementation.

**Tradeoff:** A single object simplifies storage and reprocessing but requires buffering the daily extraction in memory. Larger datasets may require streaming serialization, multipart uploads or multiple files per partition.

### ED-09 — Offset-Based Pagination

**Decision:** Retrieve source records using `$limit` and `$offset`.

The configured page size is 2,000 records.

```text
Offset 0     → 2,000 records
Offset 2000  → 2,000 records
Offset 4000  → 2,000 records
Offset 6000  → 1,269 records
```

**Rationale:**

- Straightforward implementation.
- Compatible with Socrata's query interface.
- Appropriate for observed daily extraction volumes.

**Alternative:** Keyset pagination using a deterministic cursor.

**Tradeoff:** Offset pagination can become inefficient at large offsets and is vulnerable to records shifting during extraction.

### ED-10 — Deterministic Extraction Ordering

**Decision:** Order records by:

```sql
created_date ASC, unique_key ASC
```

The secondary ordering field resolves records sharing the same creation timestamp.

**Limitation:** Deterministic ordering does not provide snapshot isolation when the source dataset changes during pagination.

### ED-11 — Half-Open Date Intervals

**Decision:** Filter source records using inclusive lower boundaries and exclusive upper boundaries.

```sql
created_date >= '2024-01-01T00:00:00'
AND created_date < '2024-01-02T00:00:00'
```

**Rationale:**

- Avoid overlapping daily boundaries.
- Prevent midnight records from appearing in adjacent partitions.
- Support deterministic historical processing.

### ED-12 — Independent Source Record Count

**Decision:** Execute a separate count query before extraction.

```sql
SELECT count(*) AS total
```

The extracted record count must match the expected source count before uploading.

**Tradeoffs:**

- Introduces an additional API request.
- Adds another potential failure point.
- Count and extraction requests do not share a transactional snapshot.
- Source mutations may cause mismatches.

Count matching improves completeness validation but does not independently prove that every expected record was retrieved.

### ED-13 — Fail-Fast Data Validation

**Decision:** Reject invalid extractions before writing to S3.

Validation checks include:

- Expected versus extracted record count.
- Presence of `unique_key`.
- Duplicate `unique_key` detection.
- Presence of `created_date`.
- Valid timestamp parsing.
- Timestamp membership within the requested interval.

A Python set is used for duplicate detection, providing average-case constant-time membership checks and approximately linear overall validation complexity.

**Alternative:** Silently remove invalid or duplicate records during ingestion.

**Rationale:** Silent removal could conceal extraction problems and compromise raw data fidelity.

### ED-14 — Separate Ingestion Coordination Function

**Decision:** Implement a reusable `ingest_daily_records()` function.

Execution sequence:

1. Calculate the daily date interval.
2. Fetch the expected source record count.
3. Extract paginated records.
4. Validate the extraction.
5. Serialize and upload records.
6. Return partition metadata.

This function can run independently of Airflow.

### ED-15 — Single Airflow Ingestion Task

**Decision:** Execute the daily ingestion sequence within one TaskFlow task.

**Rationale:**

- Avoid transferring large record collections between tasks.
- Simplify retry semantics.
- Keep extraction and validation within the same execution attempt.
- Avoid unnecessary intermediate storage.

**Alternative:** Separate extraction, validation and upload into independent Airflow tasks.

**Tradeoff:** A single task provides less granular observability and requires repeating extraction if a later operation fails.

### ED-16 — Metadata-Only XCom

**Decision:** Return only ingestion metadata through XCom.

```json
{
  "partition_date": "2024-01-01",
  "record_count": 7269,
  "bucket_name": "<data-bucket>",
  "object_key": "nyc311/raw/dt=2024-01-01/records.json"
}
```

**Rationale:** Airflow's metadata database should not be used as the primary transport mechanism for large datasets.

The actual dataset resides in S3. Airflow communicates its location and processing metadata.

This separates the control plane from the data plane.

### ED-17 — Runtime Configuration Through Airflow Variables

**Decision:** Retrieve operational configuration during task execution.

| Variable | Configured value |
|---|---|
| `nyc311_page_size` | 2000 |
| `nyc311_request_timeout` | 60 |
| `nyc311_data_bucket` | Provisioned S3 data bucket |

**Benefits:**

- Configuration changes do not require DAG code changes.
- Environment-specific values remain external to business logic.
- Avoids unnecessary metadata access during DAG parsing.

**Limitation:** Historical reprocessing uses current Variable values rather than automatically reproducing the original execution configuration.

### ED-18 — Airflow Connections for Authentication

**Decision:** Retrieve credentials and service connection information through Airflow Connections.

| Connection ID | Responsibility |
|---|---|
| `nyc311_soda` | Socrata host and application token |
| `aws_default` | AWS authentication configuration |

The Socrata token is retrieved at runtime and is not printed in application logs.

AWS authentication uses a local SSO profile without embedding static access keys in the DAG.

### ED-19 — Runtime Parameterization of API Functions

**Decision:** Parameterize page size, timeout and API base URL while preserving standalone defaults.

**Rationale:**

- Allow Airflow Variables and Connections to configure execution.
- Maintain backward compatibility with standalone scripts.
- Avoid coupling extraction functions to Airflow.

### ED-20 — Explicit Daily Data Interval Timetable

**Decision:** Use `CronDataIntervalTimetable`.

```python
schedule=CronDataIntervalTimetable(
    "0 0 * * *",
    timezone="America/New_York"
)
```

**Rationale:**

- Explicit daily data interval semantics.
- Alignment with New York calendar dates.
- Predictable partition boundaries.
- Support for scheduled and historical processing.

A normal scheduled run becomes eligible after its data interval ends.

### ED-21 — Derive Partition Dates from Execution Context

**Decision:** Retrieve `data_interval_start` from the current task context.

```python
context = get_current_context()

data_interval_start = context.get(
    "data_interval_start"
)
```

Convert the timestamp into a New York calendar date.

```python
partition_date = (
    data_interval_start
    .in_timezone("America/New_York")
    .to_date_string()
)
```

**Rationale:** The actual execution timestamp may differ substantially from the date being processed.

Using the current system date would break historical backfills and retries.

The same task implementation supports scheduled ingestion, historical backfills and reprocessing.

### ED-22 — Disable Automatic Catchup

**Decision:**

```python
catchup=False
```

**Rationale:** Avoid automatically scheduling the entire historical dataset when the DAG is first enabled.

Historical processing will be performed using explicitly controlled backfills.

**Limitation:** Missed historical intervals require an intentional recovery mechanism.

### ED-23 — Limit Concurrent DAG Runs

**Decision:**

```python
max_active_runs=1
```

**Rationale:**

- Reduce overlapping ingestion runs.
- Limit source API pressure.
- Simplify operational debugging.
- Reduce concurrent writes within the normal scheduling path.

Backfill execution also uses an explicitly configured maximum active run limit.

### ED-24 — Task-Level Retry Policy

**Decision:**

```python
retries=3
retry_delay=timedelta(minutes=2)
```

A fresh task execution receives one initial attempt and up to three additional attempts.

**Rationale:** Recover automatically from transient failures without manual intervention.

**Tradeoff:** Retrying the entire task repeats all completed ingestion operations.

The current policy does not distinguish permanent configuration errors from transient network or service failures.

### ED-25 — Exponential Backoff

**Decision:**

```python
retry_exponential_backoff=True
max_retry_delay=timedelta(minutes=15)
```

**Rationale:**

- Reduce repeated pressure on an unavailable upstream service.
- Allow additional recovery time between failures.
- Prevent indefinitely increasing retry delays.

The configured delay is not a guaranteed exact execution interval. Airflow's backoff calculation, jitter and scheduler overhead influence observed timing.

The selected values are engineering defaults, not parameters derived from a measured service-level agreement.

### ED-26 — Shared Socrata Concurrency Pool

**Decision:** Create an Airflow pool named `socrata_pool` with two slots.

```python
pool="socrata_pool"
pool_slots=1
```

**Rationale:** Restrict simultaneous execution of tasks assigned to the Socrata ingestion pool.

Pools provide shared capacity control across DAGs.

**Limitation:** A pool is not an HTTP request-per-second rate limiter. The current ingestion DAG already restricts normal concurrent DAG runs, so the pool becomes more useful when additional ingestion workflows share it.

### ED-27 — Asset-Based Orchestration

**Decision:** Declare a logical Airflow Asset.

```python
raw_311 = Asset("raw_311")
```

Associate the Asset with the ingestion task:

```python
outlets=[raw_311]
```

**Rationale:**

- Decouple producer and consumer DAGs.
- Signal successful raw data availability.
- Avoid relying exclusively on time-based coordination.
- Enable future data-aware transformation scheduling.

The Asset is a logical orchestration resource, not the physical S3 dataset.

### ED-28 — Asset Event Metadata

**Decision:** Attach partition-specific metadata to the Asset event.

```python
context["outlet_events"][raw_311].extra = {
    "partition_date": result["partition_date"],
    "record_count": result["record_count"],
    "bucket_name": result["bucket_name"],
    "object_key": result["object_key"],
}
```

**Rationale:** Downstream consumers require the actual partition location rather than assuming that their execution date matches the producer's partition date.

**Limitation:** Multiple Asset events may accumulate before downstream execution. The consumer must correctly handle multiple triggering events and repeated partition notifications.

### ED-29 — Explicit Python Module Search Path

**Decision:** Configure the shared Docker Compose environment with:

```yaml
PYTHONPATH: /opt/airflow/dags
```

**Rationale:** Ensure that DAG processor and worker processes can import shared ingestion modules consistently.

**Alternative:** Modify `sys.path` inside individual DAG files.

The environment-level configuration avoids embedding deployment-specific filesystem paths in business logic.

**Limitation:** The generic `common` package name could collide with another installed package. MWAA import behavior remains to be verified.

### ED-30 — Local Airflow Before Cloud Deployment

**Decision:** Complete ingestion development and reliability validation locally before deploying MWAA.

**Rationale:**

- Reduce infrastructure costs during development.
- Shorten debugging cycles.
- Validate business logic independently of managed infrastructure.
- Avoid troubleshooting application and cloud deployment failures simultaneously.

Local validation does not establish that MWAA networking, IAM permissions or dependency configurations are correct.

## 7. Challenges, Investigation and Resolution

### CH-01 — Transient Socrata HTTP 500

**Observed problem:** An independent source count query returned HTTP 500.

**Impact:** The expected record count was unavailable, preventing complete extraction validation.

**Investigation:**

- Examined the HTTP exception.
- Confirmed that paginated extraction could execute separately.
- Repeated the count query without changing its implementation.

**Resolution:** The count query succeeded on a subsequent attempt.

**Root cause:** Unconfirmed upstream service failure.

**Engineering lesson:** External API availability cannot be assumed. Transient failures require bounded recovery mechanisms.

### CH-02 — Python Interactive Import Error

**Observed problem:** A newly implemented function could not be imported during an interactive Python session.

**Investigation:** Reviewed module definitions and repeated the import in a fresh session.

**Resolution:** The import succeeded after restarting the session.

**Root cause:** A stale interactive module state was suspected but not independently confirmed.

**Engineering lesson:** Interactive Python sessions may retain previously imported module definitions.

### CH-03 — Interactive Python Syntax and Name Errors

**Observed problem:** A malformed pasted expression produced a syntax error. Subsequent statements referenced variables that had not been successfully initialized.

**Resolution:** Reset the interactive input and reran the ingestion sequence.

**Engineering lesson:** Secondary exceptions may be consequences of an earlier failure rather than independent defects.

### CH-04 — Local Development Environment Constraints

**Observed problem:** Initial development was performed in a resource-constrained local environment.

**Resolution:** Distributed Airflow integration was completed on a more suitable local development machine.

**Engineering lesson:** Development infrastructure capacity influences debugging reliability and execution performance.

No controlled hardware performance benchmark was conducted.

### CH-05 — Terraform Destruction Blocked by Nonempty S3 Bucket

**Observed problem:** Terraform could not destroy the data bucket because it contained raw ingestion objects.

**Investigation:** Inspected the bucket contents and identified the existing daily partitions.

**Root cause:** S3 bucket deletion requires an empty bucket when destructive force deletion is disabled.

**Resolution:** Bucket contents were removed during the earlier controlled teardown, and subsequent infrastructure inventory confirmed the bucket was absent.

**Engineering lesson:** Infrastructure lifecycle management must account for persistent data resources.

The `force_destroy=false` configuration was retained to reduce accidental data deletion risk.

### CH-06 — Airflow Shared Module Import Failure

**Observed problem:**

```text
ModuleNotFoundError: No module named 'common'
```

The DAG processor could not import:

```python
from common.ingestion import ingest_daily_records
```

**Investigation:**

1. Confirmed that shared modules existed inside the container.
2. Inspected Airflow environment information.
3. Examined Python's effective module search path.
4. Tested imports with a temporary `PYTHONPATH` override.

**Root cause:** The DAG directory was missing from the effective Python search path used by the relevant processes.

**Resolution:** Added the DAG directory to the shared Docker Compose environment.

**Validation:**

- DAG processor import succeeded.
- Worker import succeeded.
- Airflow reported no local DAG import errors.
- Ingestion DAG was discovered successfully.

### CH-07 — Recurring Socrata HTTP 503 Failures

**Observed problem:** Socrata intermittently returned:

```text
503 Service Unavailable
```

Failures occurred during both count queries and paginated extraction.

**Investigation:**

- Compared host and container requests.
- Tested authenticated and unauthenticated requests.
- Tested original and replacement application tokens.
- Tested another NYC Open Data dataset.
- Repeated requests without modifying ingestion logic.

During one incident, unauthenticated requests succeeded while authenticated requests failed across multiple tokens and datasets.

**Root cause:** The observations suggested an upstream issue potentially involving authenticated request processing. The exact service-side cause was not confirmed.

**Resolution:**

- Retained authenticated API access.
- Avoided introducing an unauthenticated fallback.
- Implemented bounded task-level retries with exponential backoff.
- Successfully recovered from a later incident automatically.

**Engineering lesson:** A transient upstream failure should not automatically be interpreted as an application defect or invalid credential.

### CH-08 — AWS SSO Cache Refresh Failure

**Observed problem:** Local Airflow workers encountered AWS SSO credential refresh failures during integration.

Observed errors included read-only filesystem errors and invalid refresh token errors.

**Investigation:**

- Inspected mounted AWS configuration and cache directories.
- Verified AWS identity using STS.
- Examined credential refresh logs.
- Compared host authentication with container authentication.

**Resolution:**

- Kept the AWS configuration mount read-only.
- Allowed the SSO cache mount to be writable for local refresh operations.
- Reauthenticated the SSO session when refresh credentials became invalid.
- Restarted the local Airflow environment during recovery.

**Validation:** The final historical reprocessing attempt logged a successful automatic SSO token refresh and completed the S3 upload.

**Limitation:** Sharing a writable SSO cache between local containers introduces security and concurrent-refresh considerations. This configuration is intended only for local development.

MWAA will use an execution role rather than a developer SSO session.

### CH-09 — Unexpected Scheduled Ingestion During Backfill

**Observed problem:** Unpausing the ingestion DAG to execute a historical backfill also allowed an eligible regular scheduled run to execute.

**Impact:** An additional December 6, 2026 partition was created.

The resulting object contained zero bytes.

**Root cause:** `catchup=False` disables automatic scheduling of the complete historical backlog but does not disable normal scheduled execution.

**Resolution:**

- Distinguished scheduled runs from explicitly requested backfills.
- Temporarily restricted the DAG's scheduling end date during reliability testing.
- Removed the temporary restriction after testing.
- Returned the DAG to a paused development state.

**Engineering lesson:** Unpausing a DAG enables its scheduling behavior; it does not exclusively enable a requested backfill.

The additional empty partition has not been deleted.

### CH-10 — Empty Partition Accepted as Successful

**Observed problem:** The scheduled December 6 extraction produced an empty raw object while the task reported success.

**Explanation:** The validation logic permits an empty extraction when the expected source count is also zero.

**Risk:** A zero-record result may represent legitimate absence of data, delayed publication or incomplete source availability.

**Resolution:** Documented source freshness as an unresolved operational requirement.

No unsupported assumption was made that the empty partition represented complete source data.

### CH-11 — Retry Attempt Number Exceeded Four

**Observed problem:** A task configured with three retries displayed a fifth execution attempt.

**Investigation:**

- Inspected the Airflow task execution history.
- Identified an earlier successful historical execution.
- Queried PostgreSQL task instance metadata.

```sql
SELECT
    task_id,
    state,
    try_number,
    max_tries
FROM task_instance
WHERE dag_id = 'nyc311_ingest'
AND run_id = 'backfill__2024-01-02T05:00:00+00:00';
```

**Observed result:**

```text
task_id | state   | try_number | max_tries
--------+---------+------------+----------
ingest  | success | 5          | 4
```

**Explanation:** Historical reprocessing preserved previous attempt history and extended the stored retry allowance.

The reprocessing operation received one initial attempt and three retries, as configured.

**Engineering lesson:** Cumulative task attempt numbers should not be interpreted as the retry count of a single reprocessing operation.

### CH-12 — Airflow Provider Deprecation Warning

**Observed warning:** Airflow emitted a deprecation warning involving `ProvidersManager.hooks`.

**Impact:** The warning did not prevent successful ingestion.

**Resolution:** No dependency changes were introduced during reliability testing.

**Known limitation:** The precise dependency call site responsible for the warning was not isolated. Future dependency upgrades should include compatibility testing.

## 8. Validation and Testing

### 8.1 Standalone Historical Extraction

Partition: January 1, 2024.

| Metric | Observed result |
|---|---:|
| Expected records | 7,269 |
| Extracted records | 7,269 |
| Unique record keys | 7,269 |
| Duplicate keys | 0 |
| Invalid timestamps | 0 |
| Pagination requests | 4 |
| Page size | 2,000 |

### 8.2 Validation Function Testing

The following scenarios were manually tested:

| Test scenario | Expected behavior | Result |
|---|---|---|
| Valid records | Accept | Pass |
| Record count mismatch | Reject | Pass |
| Duplicate record keys | Reject | Pass |
| Missing record key | Reject | Pass |
| Timestamp outside interval | Reject | Pass |
| Malformed timestamp | Reject | Pass |

These were manual validation tests rather than a comprehensive automated regression suite.

### 8.3 Standalone S3 Integration

| Partition | Records | Object size |
|---|---:|---:|
| 2024-01-01 | 7,269 | 9,518,556 bytes |
| 2024-01-02 | 9,520 | 12,427,879 bytes |
| Total | 16,789 | 21,946,435 bytes |

Both partitions were successfully uploaded during standalone testing.

The January 1 object was downloaded and its records compared with the extracted data.

The January 2 object was verified through successful ingestion and object listing; an equivalent independent content comparison was not performed.

### 8.4 Airflow Historical Backfill

The ingestion DAG successfully processed January 1, 2024, using an explicitly requested historical backfill.

Independent S3 object inspection confirmed:

| Validation | Result |
|---|---:|
| Stored records | 7,269 |
| Unique keys | 7,269 |
| Duplicate keys | 0 |
| Out-of-range timestamps | 0 |
| Content length | 9,518,556 bytes |
| Content type | application/x-ndjson |

The ingestion task returned partition metadata through XCom, which was independently verified in PostgreSQL.

### 8.5 Historical Reprocessing and Automatic Recovery

A previously successful historical run was reprocessed using the updated ingestion DAG.

The reprocessing operation encountered three consecutive HTTP 503 failures before recovering automatically.

All timestamps below are displayed in New York local time.

| Try | Start time | End time | Result |
|---|---|---|---|
| 1 | Earlier execution | Earlier execution | Success |
| 2 | 19:10:02 | 19:10:07 | HTTP 503 |
| 3 | 19:14:18 | 19:14:19 | HTTP 503 |
| 4 | 19:22:31 | 19:22:32 | HTTP 503 |
| 5 | 19:37:32 | 19:38:02 | Success |

No manual clearing or application code changes were required between the failed reprocessing attempts and the successful recovery.

### 8.6 Exponential Backoff Validation

| Retry transition | Observed waiting time |
|---|---:|
| Try 2 → Try 3 | 4 minutes 11 seconds |
| Try 3 → Try 4 | 8 minutes 12 seconds |
| Try 4 → Try 5 | 15 minutes |

The observed retry intervals increased progressively, with the final interval reaching the configured maximum retry delay.

This demonstrates automatic retry scheduling, increasing backoff intervals and successful recovery under a genuine upstream failure.

Terminal failure after retry exhaustion was not tested.

### 8.7 Successful Recovery Execution

| Metric | Observed result |
|---|---|
| Partition | 2024-01-01 |
| Successful try | 5 |
| Execution duration | 30.071 seconds |
| Pages extracted | 4 |
| Records extracted | 7,269 |
| Validation | Passed |
| AWS SSO refresh | Succeeded |
| S3 upload | Succeeded |
| Final task state | Success |

The execution duration represents one observed successful attempt and is not a throughput benchmark.

### 8.8 Idempotent S3 Overwrite Validation

The existing raw object was inspected before and after historical reprocessing.

| Parameter | Before | After |
|---|---|---|
| Object key | `nyc311/raw/dt=2024-01-01/records.json` | Unchanged |
| Content length | 9,518,556 bytes | 9,518,556 bytes |
| ETag | `8090270d3b21d9e0cdfc8b850f12a8c1` | Unchanged |
| LastModified (UTC) | 2026-12-07 22:55:30 | 2026-12-08 00:38:02 |
| Content type | application/x-ndjson | Unchanged |

Independent prefix listing after reprocessing:

```text
Total Objects: 1
Total Size: 9518556
```

**Conclusion:** Reprocessing updated the existing logical object without accumulating duplicate files.

Matching ETags and content lengths provide strong evidence of unchanged content in this test. ETags are not universally equivalent to content hashes.

### 8.9 Pool Concurrency Validation

A temporary diagnostic DAG containing four independent tasks was created.

Each task:

- Required one `socrata_pool` slot.
- Simulated 30 seconds of execution.
- Made no external API or S3 requests.

The pool contained two slots.

Observed execution:

| Task | Start time | Final state |
|---|---|---|
| worker_3 | 19:31:38 | Success |
| worker_4 | 19:31:38 | Success |
| worker_1 | 19:32:09 | Success |
| worker_2 | 19:32:09 | Success |

The DAG completed in approximately 61 seconds.

The initial screenshot showed two running tasks and two scheduled tasks. The completed execution showed two distinct start-time batches.

**Conclusion:** Observed execution was consistent with the configured pool capacity.

Not every individual task end timestamp was independently recorded, and cross-DAG contention was not separately exercised.

The temporary diagnostic DAG was removed after testing.

### 8.10 Asset Event Validation

The successful historical reprocessing created one observed `raw_311` Asset event.

| Parameter | Observed value |
|---|---|
| Asset | raw_311 |
| Producer | nyc311_ingest |
| Event timestamp | 2026-12-07 19:38:02 EST |
| Partition date | 2024-01-01 |
| Record count | 7,269 |
| Object key | nyc311/raw/dt=2024-01-01/records.json |

The Airflow UI displayed the persisted event metadata, including the destination bucket.

**Conclusion:** Asset declaration, event creation and runtime metadata publication were verified.

Downstream Asset-triggered execution remains to be implemented and tested.

## 9. Operational Configuration

| Parameter | Value |
|---|---|
| DAG ID | nyc311_ingest |
| Start date | 2024-01-01 |
| Schedule | Daily at midnight |
| Timezone | America/New_York |
| Catchup | Disabled |
| Maximum active DAG runs | 1 |
| Retries | 3 |
| Base retry delay | 2 minutes |
| Exponential backoff | Enabled |
| Maximum retry delay | 15 minutes |
| Pool | socrata_pool |
| Pool capacity | 2 |
| Slots per ingestion task | 1 |
| API page size | 2000 |
| HTTP request timeout | 60 seconds |
| Output Asset | raw_311 |
| Raw storage format | NDJSON |

The temporary scheduling end date was removed after testing.

The ingestion DAG is intended to remain paused during subsequent local transformation development.

## 10. Known Limitations and Future Improvements

| Limitation | Potential improvement |
|---|---|
| Offset pagination | Keyset pagination or source snapshot support |
| Full daily extraction buffered in memory | Streaming extraction and serialization |
| Repeated string concatenation during serialization | Buffered serialization or efficient string joining |
| Uncompressed raw objects | Evaluate compression and downstream processing tradeoffs |
| Mutable historical partitions | Object versioning or immutable snapshots |
| Single-task ingestion | Granular checkpoints for larger workloads |
| Task-level retries only | Selective request-level retry policies |
| Permanent errors consume retries | Classify retryable and non-retryable failures |
| Empty partitions accepted | Source freshness checks and explicit empty-partition policies |
| Late-arriving records not handled | Lookback windows and reconciliation |
| Count query lacks snapshot isolation | Source consistency controls |
| Pool does not enforce request rate | Dedicated rate-limiting mechanism |
| Current runtime configuration used for backfills | Versioned execution configuration |
| Basic print-based logging | Structured logging and operational metrics |
| No automated alerting | Failure notifications and monitoring |
| Manual validation tests | Automated unit and integration test suites |
| Retry exhaustion not tested | Controlled terminal failure test |
| No cross-DAG pool contention test | Multi-DAG concurrency validation |
| Single logical Asset | Multi-event consumer handling |
| Mutable object references in Asset events | Version-aware manifests where required |
| Local SSO authentication | MWAA execution role |
| Cloud deployment unverified | MWAA and EMR Serverless integration |
| Unresolved provider deprecation warning | Dependency compatibility investigation |
| Additional empty historical object remains | Controlled inspection and cleanup |

These improvements are documented rather than introduced during Phase 4 to avoid expanding the agreed implementation scope.

## 11. Interview Preparation

### Ingestion Architecture

1. Explain the complete CivicFlow ingestion architecture.
2. Why is orchestration logic separated from business logic?
3. Why did you inject the S3 client rather than create it inside the storage function?
4. Why did you use one ingestion task instead of separate extraction, validation and upload tasks?
5. How would you redesign this pipeline for hundreds of millions of records per day?

### Source Extraction

6. Why is pagination necessary?
7. How does offset pagination work?
8. What are the limitations of offset pagination?
9. How would keyset pagination improve this pipeline?
10. Why do you order by both `created_date` and `unique_key`?
11. Why do you use half-open date intervals?
12. Can source records change during pagination?
13. Why execute a separate count query?
14. Does count matching guarantee extraction completeness?
15. How would you handle upstream API rate limits?

### Storage and Data Quality

16. Why did you choose NDJSON over JSON arrays?
17. Why will the curated layer use Parquet?
18. How does Spark process NDJSON files?
19. Why partition raw data by date?
20. What is the difference between an S3 prefix and a filesystem directory?
21. How does your ingestion pipeline achieve idempotency?
22. Does idempotency guarantee exactly-once processing?
23. What happens if two tasks write the same S3 object simultaneously?
24. What happens when historical source records change?
25. Why reject duplicate keys instead of silently removing them?
26. What is the time and space complexity of duplicate detection?
27. How would you handle legitimate empty partitions?
28. Does an identical S3 ETag always prove identical file contents?

### Airflow Scheduling and Execution

29. What is the difference between a DAG and a DAG run?
30. What is a task instance?
31. What is the difference between `start_date`, `logical_date` and `data_interval_start`?
32. Why derive partition dates from the execution context?
33. Why use an explicit data interval timetable?
34. What happens during daylight saving time transitions?
35. What is the difference between catchup and backfill?
36. Why did you configure `catchup=False`?
37. What happens when a paused DAG is unpaused?
38. What is the difference between unpausing and triggering a DAG?
39. How do Airflow Connections differ from Variables?
40. Why retrieve configuration at task execution time?
41. What is XCom, and why should large datasets not be passed through it?
42. How do Airflow's scheduler, executor and workers interact?

### Reliability and Concurrency

43. How many total attempts does `retries=3` permit for a fresh task?
44. How does exponential backoff reduce upstream pressure?
45. Why configure a maximum retry delay?
46. Why might observed retry delays differ from the base retry delay?
47. Why did the reprocessed task display Try 5?
48. What happens if every retry fails?
49. What errors should not be retried?
50. What is the difference between request-level and task-level retries?
51. How do Airflow pools control concurrency?
52. What is the difference between `max_active_runs`, `max_active_tasks`, `parallelism` and pool slots?
53. Is an Airflow pool an API rate limiter?
54. How did you validate the pool configuration?
55. Does a task waiting for a retry occupy a pool slot?

### Asset-Based Orchestration

56. What is an Airflow Asset?
57. What is the difference between an Asset and a physical dataset?
58. What does `outlets=[raw_311]` accomplish?
59. When is an Asset event emitted?
60. Why attach metadata to an Asset event?
61. How do Asset event metadata and XCom differ?
62. How should a downstream DAG handle multiple triggering Asset events?
63. What happens if the same partition produces multiple events?
64. How would you handle a raw partition being overwritten before its consumer processes it?

### AWS and Infrastructure

65. How does Airflow's S3Hook authenticate to AWS?
66. Why use SSO locally instead of static access keys?
67. How will authentication differ in MWAA?
68. Why did the SSO cache require write access?
69. What are the risks of sharing credential caches across containers?
70. Why did Terraform fail to destroy a nonempty S3 bucket?
71. Why avoid enabling `force_destroy` by default?
72. How would you troubleshoot an S3 AccessDenied error?

### Failure Scenarios and System Design

73. Describe the Socrata HTTP 503 incident and its recovery.
74. How would you investigate an API returning HTTP 200 with incomplete data?
75. What happens if extraction succeeds but validation fails?
76. What happens if validation succeeds but S3 upload fails?
77. What happens if S3 upload succeeds but the task fails before publishing its Asset event?
78. How would you handle delayed source data publication?
79. How would you detect and reconcile missing daily partitions?
80. How would you implement historical backfills without overwhelming the source API?
81. How would you monitor ingestion reliability and freshness?
82. How would you migrate this ingestion pipeline from batch processing to near-real-time processing?

## 12. Phase 4 Completion Summary

Phase 4 established a locally validated ingestion pipeline with:

- Reusable Python extraction and storage modules.
- Daily partitioned NDJSON storage in Amazon S3.
- Record-level and partition-level validation.
- Deterministic and idempotent object writes.
- Runtime configuration through Airflow Variables and Connections.
- Explicit daily data interval scheduling.
- Historical backfill and reprocessing support.
- Automatic retries with exponential backoff.
- Shared concurrency control.
- Metadata-only XCom communication.
- Asset event publication with partition metadata.

The pipeline successfully recovered from three consecutive upstream HTTP 503 failures and reprocessed a historical partition containing 7,269 records without creating duplicate files.

Phase 4 provides the ingestion foundation for the upcoming PySpark transformation pipeline.

The implementation is locally validated but should not yet be described as fully production-deployed. Managed cloud execution, downstream Asset consumption, broader failure testing, monitoring and source freshness handling remain future work.