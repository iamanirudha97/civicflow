# CivicFlow — Phase 3 Engineering Report

**Phase:** Local Airflow Setup and Orchestration Fundamentals  
**Date:** December 7, 2026  
**Status:** Implementation completed; documentation and version control pending  
**Project:** NYC 311 End-to-End Data Engineering Pipeline

---

## 1. Objectives

- Establish a reproducible local Airflow development environment.
- Understand Airflow architecture and orchestration fundamentals.
- Configure secure external service connections.
- Implement runtime configuration using Airflow Variables.
- Integrate local Airflow with Terraform-provisioned AWS infrastructure.
- Validate S3 storage operations from Airflow workers.
- Prepare the environment for production ingestion DAG development and eventual MWAA deployment.

## 2. Technology Stack

| Component | Technology |
|---|---|
| Orchestration | Apache Airflow 3.3.1 |
| Runtime | Python 3.12 |
| Containerization | Docker and Docker Compose |
| Executor | CeleryExecutor |
| Metadata database | PostgreSQL 16 |
| Message broker | Redis 7.2 |
| Dependency management | uv |
| Infrastructure management | Terraform |
| AWS provider | HashiCorp AWS 6.74.0 |
| Object storage | Amazon S3 |
| Local AWS authentication | IAM Identity Center (SSO) |
| External data source | NYC Open Data Socrata API |
| Credential encryption | Fernet |

## 3. System Architecture

The local Airflow environment consists of seven persistent services:

| Service | Responsibility |
|---|---|
| API Server | Serves the Airflow UI and APIs |
| Scheduler | Determines which task instances are eligible for execution |
| DAG Processor | Discovers, parses and serializes DAG definitions |
| Celery Worker | Executes scheduled tasks |
| Triggerer | Handles asynchronous triggers for deferrable tasks |
| PostgreSQL | Stores orchestration metadata and configured Celery results |
| Redis | Acts as the Celery message broker |

An additional initialization service performs database migrations and initial user configuration.

### 3.1 Task Execution Flow

```mermaid
flowchart TD
    A[DAG Python Files] --> B[DAG Processor]
    B --> C[(PostgreSQL)]
    C --> D[Scheduler]
    D --> E[Redis Broker]
    E --> F[Celery Worker]
    F --> G[Airflow Execution API]
    G --> C
    F --> H[External APIs]
    F --> I[Amazon S3]
    J[Airflow UI] --> K[API Server]
    K --> C
```

### 3.2 Control Plane and Data Plane

Airflow manages scheduling, execution state, dependencies and operational metadata.

Amazon S3 stores actual pipeline datasets.

Large datasets should not be transferred through Airflow XComs or stored in the Airflow metadata database.

## 4. Engineering Decisions

### ED-01: Docker-Based Airflow Deployment

**Decision:** Run Airflow using Docker Compose rather than a native Python installation.

**Rationale:**

- Isolates runtime dependencies.
- Provides a reproducible multi-service environment.
- Separates orchestration services.
- Simplifies environment recovery.
- Provides practical exposure to distributed task execution.

**Alternative:** Native Airflow installation using a Python virtual environment.

**Tradeoff:** Docker introduces additional memory consumption, networking complexity and container management overhead.

### ED-02: Explicit Python Runtime Version

**Decision:** Use the `apache/airflow:3.3.1-python3.12` Docker image.

**Rationale:** Explicit runtime versioning reduces environment inconsistencies and supports alignment with the intended cloud deployment.

**Tradeoff:** Airflow, Python and provider compatibility must be reviewed before upgrades.

### ED-03: Separate Development and Runtime Dependencies

**Decision:** Use uv for local Python dependency management while executing Airflow tasks inside Docker.

Airflow is available as a development dependency for local editor support.

The Docker image remains the actual orchestration runtime.

**Tradeoff:** Local and container dependency versions must remain compatible.

### ED-04: CeleryExecutor

**Decision:** Retain the CeleryExecutor architecture provided by the Airflow Docker Compose configuration.

**Rationale:**

- Supports distributed task execution.
- Separates scheduling from execution.
- Demonstrates message broker-based task dispatch.
- Provides relevant experience for managed Airflow environments.

**Alternative:** LocalExecutor.

**Tradeoff:** CeleryExecutor requires additional infrastructure, including Redis and worker services.

### ED-05: PostgreSQL Metadata Database

**Decision:** Use PostgreSQL rather than SQLite.

PostgreSQL stores orchestration metadata, including:

- DAG runs.
- Task instances.
- Task execution states.
- Connections.
- Variables.
- XCom records.
- Serialized DAG information.

**Tradeoff:** PostgreSQL requires persistent storage, database initialization and operational management.

### ED-06: Persistent Metadata Storage

**Decision:** Store PostgreSQL data in a Docker named volume.

**Rationale:** Metadata should survive normal container restarts and recreation.

**Limitation:** Removing the named volume or losing Docker's local data can destroy orchestration history and configuration.

### ED-07: Bind-Mounted Development Files

**Decision:** Bind-mount DAGs, logs, configuration and plugins into Airflow containers.

**Rationale:** Allows DAG development without rebuilding the Docker image for every code change.

**Tradeoff:** Host filesystem permissions and mount configuration must be managed correctly.

### ED-08: Fernet Encryption

**Decision:** Configure an explicit Fernet key for Airflow metadata encryption.

Fernet protects sensitive Connection fields and Variable values stored in the metadata database.

The key is stored outside version control.

**Limitation:** Fernet does not encrypt the entire metadata database, task logs or every XCom value.

Losing the original Fernet key can make previously encrypted values unreadable.

### ED-09: TaskFlow API

**Decision:** Use Airflow's TaskFlow API for Python-based orchestration.

```python
from airflow.sdk import dag, task
```

**Rationale:**

- Reduces operator boilerplate.
- Supports Python-native task definitions.
- Automatically establishes dependencies when task outputs are passed as inputs.
- Improves readability for custom ingestion workflows.

Dedicated operators remain appropriate for external service integrations.

### ED-10: Runtime Execution Instead of Parse-Time Execution

**Decision:** Perform external API requests, AWS operations and configuration retrieval inside tasks.

DAG parsing should primarily construct the orchestration graph.

**Rationale:** External operations during parsing can introduce unnecessary network requests, slow discovery and cause DAG import failures.

### ED-11: Metadata-Only XComs

**Decision:** Use XComs for lightweight task communication.

Example:

```python
{
    "partition_date": "2024-01-01",
    "record_count": 7269,
    "bucket_name": "<data-bucket>",
    "object_key": "nyc311/raw/dt=2024-01-01/records.json"
}
```

Actual datasets remain in S3.

**Rationale:** Prevents large payloads from unnecessarily increasing metadata database storage and serialization overhead.

### ED-12: Explicit Data Interval Scheduling

**Decision:** Use explicit data interval timetable semantics for daily partition processing.

```python
CronDataIntervalTimetable(
    "0 0 * * *",
    timezone="America/New_York"
)
```

**Rationale:** NYC 311 ingestion requires daily source-aligned time windows.

The partition date should be derived from the data interval rather than the task's actual execution time.

### ED-13: Timezone-Aware Partitioning

**Decision:** Use `America/New_York` for source-aligned daily partition boundaries.

Airflow maintains timezone-aware timestamps, with UTC used internally.

```python
partition_date = (
    context["data_interval_start"]
    .in_timezone("America/New_York")
    .to_date_string()
)
```

**Rationale:** Prevents UTC date boundaries from incorrectly defining NYC calendar-day partitions.

**Tradeoff:** Daylight saving transitions can produce calendar days containing 23 or 25 elapsed hours.

### ED-14: Task-Level Retries

**Decision:** Use Airflow task retries for transient execution failures.

Concepts explored:

- Retry count.
- Retry delay.
- Exponential backoff.
- Task attempt numbers.
- Permanent failures.
- `AirflowFailException`.

**Tradeoff:** Retrying a task generally re-executes the task from its beginning rather than resuming from the exact failure point.

Storage operations must therefore support safe re-execution.

### ED-15: Trigger Rules and Failure Propagation

**Decision:** Study explicit trigger rules for cleanup, notifications and failure detection.

Trigger rules explored:

- `all_success`
- `one_failed`
- `all_done`

A watcher task was introduced in a learning DAG to prevent successful cleanup tasks from masking upstream failures in the overall DAG run status.

### ED-16: Controlled Historical Backfilling

**Decision:** Distinguish automatic catchup from explicitly initiated backfills.

Historical runs were executed using Airflow's backfill functionality with controlled concurrency.

**Rationale:** Historical ingestion should be repeatable without overwhelming external APIs or compute resources.

### ED-17: Airflow Connections for Credentials

**Decision:** Store external service connection information using Airflow Connections.

Configured connections:

| Connection ID | Purpose |
|---|---|
| `nyc311_soda` | Socrata API configuration and application token |
| `aws_default` | AWS authentication and regional configuration |

The Socrata token is stored in the Connection password field and retrieved at runtime for the `X-App-Token` HTTP header.

It is not used as an HTTP Basic Authentication password.

### ED-18: Airflow Variables for Runtime Configuration

**Decision:** Store non-secret runtime configuration using Airflow Variables.

| Variable | Value |
|---|---|
| `nyc311_page_size` | 2000 |
| `nyc311_request_timeout` | 60 |
| `nyc311_data_bucket` | Terraform data bucket output |

Variables are retrieved inside executing tasks.

Numeric values are explicitly converted from strings.

**Limitation:** Variables are mutable shared configuration. They should not be used to transfer run-specific task outputs.

### ED-19: AWS SSO Instead of Static Access Keys

**Decision:** Authenticate local Airflow AWS operations using IAM Identity Center.

The AWS Connection uses the existing CivicFlow SSO profile.

**Rationale:**

- Avoids long-lived IAM access keys.
- Uses temporary AWS credentials.
- Supports centralized permission management.

For MWAA, the intended authentication mechanism is an IAM execution role rather than a local SSO profile.

### ED-20: AWS Configuration and SSO Cache Mounting

**Decision:** Mount the AWS configuration and SSO cache into the local Airflow environment.

```yaml
- ${HOME}/.aws/config:/home/airflow/.aws/config:ro
- ${HOME}/.aws/sso/cache:/home/airflow/.aws/sso/cache:rw
```

The configuration file is read-only.

The SSO cache is writable to support token refresh.

**Security tradeoff:** Containers inheriting these mounts can access the SSO cache, and writable access allows modification of cached authentication data.

This configuration is restricted to local development and is not intended for MWAA.

### ED-21: Terraform State Reconciliation

**Decision:** Inspect actual AWS resources before recreating infrastructure after losing local Terraform state.

Verified absence of:

- S3 buckets.
- CivicFlow VPC.
- MWAA execution role.
- EMR execution role.

A fresh deployment was selected instead of importing existing resources.

The Terraform plan contained 26 resources to create and no modifications or deletions.

### ED-22: S3Hook for Airflow Storage Integration

**Decision:** Use Airflow's Amazon provider and `S3Hook` to validate storage connectivity.

Methods exercised:

- `load_string()`
- `check_for_key()`
- `read_key()`
- `delete_objects()`

**Rationale:** Hooks integrate AWS operations with Airflow's connection management while abstracting common SDK operations.

### ED-23: Isolated Diagnostic DAGs

**Decision:** Maintain separate learning and connectivity DAGs.

| DAG | Purpose |
|---|---|
| `hello_airflow` | Orchestration fundamentals |
| `hello_catchup` | Scheduling, catchup and backfill |
| `test_connections` | External service authentication |
| `test_variables` | Runtime configuration |
| `test_s3` | S3 storage operations |

Diagnostic DAGs are not dependencies of the production ingestion workflow.

### ED-24: Diagnostic Object Isolation

**Decision:** Store temporary S3 test objects under `_tests/`.

```text
_tests/airflow_connectivity.txt
```

This prevents diagnostic files from mixing with raw, curated or gold datasets.

The test overwrites an existing diagnostic object when rerun and deletes it after validation.

Concurrent executions using the same key are not supported by this test design.

## 5. Airflow Fundamentals Covered

### 5.1 DAGs and Task Instances

A DAG defines workflow structure and dependencies.

A DAG run represents one execution of that workflow.

A task instance represents a particular task within a particular DAG run.

### 5.2 Sequential and Parallel Execution

Implemented learning workflows demonstrating:

- Sequential dependencies.
- Fan-out execution.
- Fan-in execution.
- Independent tasks.
- Explicit control dependencies.
- Implicit TaskFlow data dependencies.

Parallel task execution remains subject to executor capacity, pools and concurrency limits.

### 5.3 Operators and Hooks

Operators define units of work.

Hooks provide reusable interfaces for interacting with external systems.

Explored:

- Python TaskFlow tasks.
- EmptyOperator.
- BashOperator.
- BaseHook.
- AwsBaseHook.
- S3Hook.

### 5.4 Configuration and Communication

| Mechanism | Purpose | Scope |
|---|---|---|
| Connection | External service configuration and credentials | Shared |
| Variable | Runtime configuration | Shared |
| XCom | Task output and communication | Run/task scoped |
| Execution context | Scheduling and execution metadata | Task execution |
| S3 | Dataset storage | External persistent storage |

### 5.5 Scheduling Concepts

Explored:

- Logical dates.
- Actual execution timestamps.
- Data intervals.
- Cron scheduling.
- Manual triggering.
- Catchup.
- Backfilling.
- Timezone conversion.
- Daylight saving considerations.

## 6. Challenges, Investigation and Resolution

### CH-01: Dependency Compatibility Conflict

**Problem:** Airflow dependency constraints conflicted with the initially selected `python-dotenv` version.

**Investigation:** Inspected Airflow constraints and dependency resolution output.

**Resolution:** Aligned dependency versions with the selected Airflow environment.

**Lesson:** Individually valid package versions do not guarantee compatibility within a complete dependency graph.

### CH-02: Local Resource Constraints

**Problem:** The initial development machine had limited memory available for the multi-container Airflow environment.

**Resolution:** Deferred heavier execution until a more suitable development machine was available.

**Lesson:** Distributed development environments require resource planning even when individual services are lightweight.

### CH-03: Local Development Environment Loss

**Problem:** Local project files, Docker state and Terraform state were lost during MacBook recovery.

**Investigation:** Inspected available local files, Docker containers, volumes and repository history.

**Resolution:**

- Recovered committed project files from GitHub.
- Reinstalled and validated development tools.
- Recreated the Python environment.
- Restored local environment configuration.
- Reinitialized Airflow services.
- Recreated Connections and Variables.
- Reconciled and restored AWS infrastructure.

**Lesson:** Version-controlled infrastructure definitions enable reconstruction, but Git does not replace secure backups of state, credentials and persistent application data.

### CH-04: PostgreSQL Port Mapping Conflict

**Problem:** PostgreSQL was incorrectly configured to use the host port intended for the Airflow API server.

**Resolution:** Corrected PostgreSQL's host port mapping to port 5432 while retaining port 8080 for Airflow.

**Lesson:** Container ports and host ports must be distinguished when multiple services share a development machine.

### CH-05: Local Airflow Import Resolution

**Problem:** The local Python environment could not resolve Airflow imports used in DAG files.

**Resolution:** Added the appropriate Airflow development dependency and configured the editor to use the project virtual environment.

**Lesson:** A functioning Docker runtime does not automatically provide dependencies to the host editor or Python language server.

### CH-06: DAG Run Failure Masked by Cleanup

**Problem:** A learning DAG reported overall success despite an upstream task failure.

**Investigation:** Examined task states, trigger rules and leaf-task behavior.

**Root cause:** Successful terminal cleanup tasks masked upstream failures in the DAG run's final state evaluation.

**Resolution:** Added a watcher task with explicit failure propagation.

**Validation:** The failure scenario was confirmed by the developer. The corresponding successful execution path was not separately validated.

**Lesson:** DAG run success must reflect business workflow success, not merely successful cleanup.

### CH-07: Incorrect Backfill CLI Argument

**Problem:** The initial backfill command used an unsupported argument.

**Resolution:** Replaced it with the supported `--reprocess-behavior` argument.

**Lesson:** CLI interfaces can differ across Airflow versions. Commands must be validated against the installed version.

### CH-08: Backfill Date Boundary Mismatch

**Problem:** A date-only backfill range omitted an intended NYC calendar-day partition.

**Investigation:** Compared requested dates, UTC timestamps and New York logical dates.

**Resolution:** Used explicit timezone-aware timestamp boundaries.

**Validation:** Backfill runs for December 1, 2 and 3 were observed as successful.

**Lesson:** Historical processing ranges must align with the workflow's actual timezone and scheduling semantics.

### CH-09: Missing AWS SSO Configuration in Containers

**Problem:** Containerized Airflow did not automatically inherit host AWS authentication configuration.

**Investigation:** Inspected the host AWS configuration, container home directory and available credential sources.

**Resolution:** Mounted the AWS configuration and SSO cache into the Airflow environment.

**Validation:** Successfully executed AWS STS identity retrieval from the container.

**Lesson:** Containers have isolated filesystems and credential discovery environments.

### CH-10: Read-Only SSO Cache Prevented Token Refresh

**Problem:** AWS operations failed when Botocore attempted to refresh an SSO token.

**Observed error:**

```text
OSError: [Errno 30] Read-only file system
```

**Investigation:** Examined the credential refresh stack trace and cache mount configuration.

A host-side SSO login alone did not resolve the subsequent Airflow failure.

**Root cause:** The read-only cache mount prevented Botocore from writing refreshed authentication data.

**Resolution:** Changed only the SSO cache mount to read-write.

**Validation:** Airflow successfully retrieved AWS identity information and listed S3 buckets.

**Tradeoff:** Writable authentication cache access increases the local container trust boundary.

### CH-11: Invalid SSO Refresh Token

**Problem:** A subsequent AWS task failed during credential refresh.

**Observed errors:**

```text
InvalidGrantException
Invalid refresh token provided
TokenRetrievalError
```

**Investigation:** Examined the token refresh failure and existing authentication session.

**Resolution:**

1. Stopped Airflow containers.
2. Logged out of AWS SSO.
3. Established a fresh SSO session.
4. Verified host AWS identity.
5. Restarted Airflow services.
6. Reran the failed AWS task.

**Validation:** Host authentication was verified, and successful task execution was confirmed by the developer.

**Root cause status:** Unconfirmed. An expired, invalidated or stale authentication session was implicated. Concurrent refresh behavior remains a possible contributing factor but was not established.

**Lesson:** Temporary authentication introduces session lifecycle and refresh failure scenarios that applications must handle.

### CH-12: Socrata Authenticated API Requests Returned HTTP 503

**Problem:** The Socrata Connection test failed despite successful token retrieval.

**Observed response:**

```json
{
    "message": "Service unavailable",
    "errorCode": "service-unavailable",
    "data": {}
}
```

**Investigation:**

| Test | Result |
|---|---|
| Airflow request with application token | HTTP 503 |
| Host request without token | HTTP 200 |
| Container request without token | HTTP 200 |
| Host request with original token | HTTP 503 |
| Request with replacement token | HTTP 503 |
| Different NYC dataset without token | HTTP 200 |
| Different NYC dataset with replacement token | HTTP 503 |

**Findings:**

- General network connectivity was functional.
- The failure was not exclusive to Docker.
- The failure was not exclusive to the NYC 311 dataset.
- Replacing the application token did not resolve the issue.
- Requests containing the application token consistently failed during the investigation.

**Decision:** Retain the replacement application token and defer authenticated API validation.

**Root cause status:** Unconfirmed. Evidence suggests a problem associated with authenticated request processing, but the exact platform-side or account-side cause was not established.

**Status:** Open external blocker.

**Lesson:** Controlled comparisons across environments, credentials and endpoints are more useful than repeatedly changing unrelated application code.

### CH-13: Lost Terraform State

**Problem:** Terraform configuration was recovered, but the local state file was unavailable.

**Observed error:**

```text
No state file was found!
```

**Investigation:** Queried actual AWS resources before attempting infrastructure recreation.

**Findings:**

- S3 bucket listing was empty.
- CivicFlow VPC was absent.
- Both execution roles returned `NoSuchEntity`.

**Resolution:** Selected fresh infrastructure deployment.

Terraform initialization reused AWS provider 6.74.0 from the committed dependency lock file.

Formatting and configuration validation succeeded.

Execution plan:

```text
Plan: 26 to add, 0 to change, 0 to destroy.
```

Deployment completion was confirmed by the developer. The data bucket output was subsequently retrieved, and Airflow storage operations succeeded.

**Lesson:** Missing Terraform state does not imply missing cloud infrastructure. Resource reconciliation must precede infrastructure recreation.

### CH-14: Delayed DAG Discovery

**Problem:** The newly created `test_s3` DAG did not immediately appear in the Airflow UI.

**Investigation:**

- Verified all Docker services were healthy.
- Confirmed the DAG file existed on the host.
- Confirmed the same file was visible inside the DAG Processor.
- Confirmed matching file sizes of 1753 bytes.
- Checked registered import errors.
- Inspected registered DAGs.
- Reviewed DAG Processor logs.

**Findings:** Airflow created permissions for `test_s3` and performed DAG serialization activity at approximately 14:29:56 EST.

**Resolution:** The DAG became available and executed successfully without a reported code change or container restart.

**Likely cause:** Normal DAG discovery and processing delay.

**Root cause status:** Not conclusively established.

**Lesson:** Diagnose discovery, parsing and metadata registration before restarting services or modifying valid DAG definitions.

## 7. Validation Results

### 7.1 Infrastructure and Runtime

| Validation | Result |
|---|---|
| Docker service health | Passed |
| PostgreSQL availability | Passed |
| Redis availability | Passed |
| Airflow UI availability | Passed |
| DAG Processor operation | Passed |
| DAG file bind mounting | Passed |
| DAG execution | Passed |
| Terraform initialization | Passed |
| Terraform formatting | Passed |
| Terraform configuration validation | Passed |
| Terraform deployment plan | Passed |
| Terraform deployment | Developer-confirmed |

### 7.2 Orchestration

| Validation | Result |
|---|---|
| Sequential task execution | Passed |
| Parallel task execution | Developer-confirmed |
| TaskFlow dependencies | Developer-confirmed |
| XCom communication | Developer-confirmed |
| Metadata-only XCom design | Developer-confirmed |
| Task retry behavior | Developer-confirmed |
| Watcher failure propagation | Developer-confirmed |
| Timezone conversion | Passed |
| Historical backfill execution | Passed |

### 7.3 Connections and Variables

| Validation | Result |
|---|---|
| Socrata Connection creation | Passed |
| Socrata encrypted password storage | Passed |
| Socrata token retrieval | Passed |
| Authenticated Socrata API request | Blocked |
| AWS SSO authentication | Passed |
| AWS STS identity retrieval | Passed |
| S3 bucket listing | Passed |
| Variable creation | Developer-confirmed |
| Variable encryption inspection | Developer-confirmed |
| Runtime Variable retrieval | Developer-confirmed |
| Numeric Variable conversion | Developer-confirmed |
| Dynamic Variable updates | Developer-confirmed |
| Data bucket Variable retrieval | Passed through S3 task |

### 7.4 S3 End-to-End Connectivity

**Execution date:** December 7, 2026  
**DAG:** `test_s3`  
**Task:** `validate_s3`

| Operation | Result |
|---|---|
| Retrieve AWS SSO authentication | Passed |
| Retrieve destination bucket configuration | Passed |
| Upload diagnostic object | Passed |
| Verify object existence | Passed |
| Retrieve object contents | Passed |
| Compare retrieved contents with original payload | Passed |
| Delete diagnostic object | Passed |
| Verify object absence | Passed |

Observed execution logs:

```text
14:31:18 Loading cached SSO token for civicflow
14:31:20 Object uploaded successfully
14:31:20 Object existence verified
14:31:22 Object content validated
14:31:22 Deleted: ['_tests/airflow_connectivity.txt']
14:31:22 Object deleted successfully
14:31:22 S3 connectivity validation successful
14:31:22 Done. Returned value was: None
```

The observed interval from initial authentication logging to task completion was approximately four seconds.

This is an individual diagnostic observation, not a formal performance benchmark.

Independent AWS CLI cleanup verification was requested but its output was not recorded.

## 8. Known Limitations

1. Authenticated Socrata API connectivity remains unresolved.
2. The exact cause of the Socrata HTTP 503 responses is unconfirmed.
3. Terraform state remains local without remote state locking.
4. Local Airflow authentication depends on an active AWS SSO session.
5. Writable SSO cache access expands the local security trust boundary.
6. AWS configuration mounts are inherited by multiple Airflow services.
7. MWAA execution role permissions have not been validated through actual MWAA workloads.
8. EMR Serverless execution permissions remain untested.
9. NAT gateways and private subnet internet connectivity are deferred.
10. Local Airflow uses development-oriented authentication and networking settings.
11. Local Docker metadata storage does not provide production-grade disaster recovery.
12. Variable provisioning is manual.
13. Variables are mutable and do not automatically preserve historical configuration versions.
14. Diagnostic S3 executions share a fixed object key.
15. Diagnostic object cleanup may not execute if an earlier operation fails.
16. No formal Airflow performance or concurrency benchmarks have been conducted.
17. Duplicate historical entries observed in the DAG CLI listing remain unexplained.
18. The production ingestion DAG has not yet been integrated.
19. Pools, Assets and production concurrency controls require further implementation.

## 9. Security Considerations

The following practices were maintained:

- No long-lived AWS access keys were introduced.
- Sensitive Connection fields use Fernet encryption.
- AWS configuration is mounted read-only.
- AWS credentials files are not mounted into Airflow.
- S3 public access blocking is configured.
- Terraform state and environment files remain outside version control.
- API tokens and Fernet keys must not appear in public engineering reports.
- Diagnostic objects are isolated from production dataset prefixes.

Before cloud deployment, local development settings must be replaced with appropriate managed authentication, IAM execution roles and production security controls.

## 10. Interview Preparation

### Airflow Architecture

1. What is the difference between the Scheduler, DAG Processor and Worker?
2. Why does CeleryExecutor require a message broker?
3. What information does the Airflow metadata database store?
4. What happens between triggering a DAG and executing a task?
5. Why should external API calls not execute during DAG parsing?
6. How would you diagnose a DAG that does not appear in the UI?

### Orchestration

7. What is the difference between a DAG, DAG run and task instance?
8. How does TaskFlow automatically establish task dependencies?
9. What is the difference between task parallelism and concurrency limits?
10. How can successful cleanup tasks mask upstream failures?
11. How does a watcher task address failure propagation?
12. What happens when an Airflow task is retried?
13. How does clearing a failed task differ from triggering a new DAG run?

### Data Management

14. Why should large datasets not be transferred through XCom?
15. What is the difference between Connections, Variables and XComs?
16. Why should Variables be retrieved at runtime?
17. How could concurrent DAG runs interfere when using shared Variables?
18. Why should partition dates derive from data intervals?

### Scheduling

19. What is the difference between logical date and execution time?
20. What is the difference between catchup and backfill?
21. How does timezone selection affect daily ingestion partitions?
22. How should pipelines handle daylight saving transitions?
23. How can historical processing overload a source API?

### Security and Cloud Integration

24. What is the difference between authentication and authorization?
25. Why use AWS SSO instead of static access keys?
26. Why did the read-only SSO cache cause token refresh failures?
27. How would AWS authentication differ between local Airflow and MWAA?
28. What does Fernet encrypt in Airflow?
29. What is the difference between an Airflow Hook and a Boto3 client?
30. How would you diagnose an API request that succeeds without a token but fails with one?

### Infrastructure and Reliability

31. What information does Terraform state contain?
32. Why is losing Terraform state dangerous?
33. When should Terraform import be used instead of resource recreation?
34. Why should production Terraform deployments use remote state?
35. How do deterministic S3 object keys support idempotent execution?
36. What happens if an ingestion task fails after uploading data?
37. How would you prevent concurrent tasks from overwriting the same partition?
38. How would you make the diagnostic S3 cleanup more reliable?

## 11. Phase Completion Assessment

Phase 3 established a functioning local Airflow environment with verified AWS storage integration.

The project now supports:

- Containerized orchestration.
- DAG discovery and execution.
- Distributed task execution fundamentals.
- Runtime configuration management.
- Encrypted external service configuration.
- Temporary AWS authentication.
- S3 read, write and delete operations.
- Historical scheduling and backfill fundamentals.

Authenticated Socrata API connectivity remains an open dependency for live ingestion.

The next implementation milestone is integrating the existing daily ingestion service into a production-oriented Airflow DAG.

No additional cloud compute services were provisioned during this phase.

## 12. Next Steps

- Integrate the existing ingestion service into `nyc311_ingest.py`.
- Retrieve the Socrata token through an Airflow Connection.
- Retrieve ingestion configuration through Airflow Variables.
- Derive daily partition boundaries from Airflow data intervals.
- Configure task retries and scheduling.
- Publish ingestion metadata through XCom.
- Implement the raw dataset Asset.
- Validate daily ingestion after authenticated source connectivity is restored.
- Complete Phase 4 documentation and version control.

---

**End of Phase 3 Engineering Report**