# Phase 10 — Documentation and Final Report

**Project:** CivicFlow
**Status:** Completed
**AWS Region:** us-east-1

## 1. Implementation

| Deliverable (assignment) | File |
|---|---|
| README: overview, AWS setup, Airflow configuration, how to run, transformations, backfill proof, repository map (§11) | `README.md` |
| Architecture diagram (§12) | `docs/architecture.png`, built by `scripts/draw_architecture.py` |
| Design decisions: state, partitions, backfill, data quality | `docs/design.md` |
| EMR Serverless setup and job submission | `infra/emr_serverless.md` |
| IAM roles and policies | `infra/iam.md` |
| Sample output: schemas and rows | `sample_output/README.md` (2024-01-03, curated and all 8 gold tables) |
| Operations | `docs/runbook.md` |

The diagram shows the SODA API; the MWAA environment with its three DAGs, Variables, Connections, pools and Asset links; how the EMR job is submitted (`StartJobRun`) and awaited (deferred, triggerer polls `GetJobRun`); the S3 zones with their partition keys; and both IAM roles with their access.

## 2. Engineering Challenges and Bottlenecks

### CH-01 — Docs drift from code

The first README draft had facts from memory that were wrong: asset URIs (the assets are named `Asset("raw_311")`, with no URI), gold column names (`unknown_requests`, not `unknown_status_requests`; there is no `closed_rate` and no count column in the resolution tables), and the backfill range (the logical date is the start of the interval, so the January range is 2024-01-01 → 2024-01-31, not 01-02 → 02-01). Every table in the README and `infra/*.md` was then checked against the DAGs, `spark/*.py` and `iam.tf`.

### CH-02 — Teardown would fail

`terraform destroy` fails on non-empty buckets, because they are not `force_destroy`, and the artifacts bucket is versioned. The runbook lists the steps to empty them first, rather than adding `force_destroy` to Terraform.

### CH-03 — Account ID in bucket names

Bucket names contain the account ID. Every doc writes `<acct>`, and sample output was generated from local evidence files, not live listings.

## 3. Engineering Decisions and Tradeoffs

| Decision | Alternative | Reason |
|---|---|---|
| Diagram drawn by a script (matplotlib) | draw.io, a Mermaid diagram | Can be regenerated from the repo with no extra tool; renders the same on GitHub |
| `docs/design.md` explains *why*; README explains *what* and *how* | One long README | The README stays a setup and run guide |
| Sample output from a saved day (2024-01-03) | A live S3 read | No account details; the same day is used in the Phase 7 proof |
| Runbook as a table of failure → cause → action | Prose | Faster to use during a failure |

## 4. Validation Results

| Check | Result |
|---|---|
| README sections against assignment §11 | All present: overview, AWS setup, Airflow config (Variables, Connections, token, Assets), how to run (deploy, normal run, backfill with range and throttling), transformations, backfill proof, repository map |
| Diagram against §12 | API, MWAA DAGs with Variables, Connections and Assets, EMR submit and wait, S3 zones with partitions, IAM roles: all shown |
| Facts against code | DAG settings, Assets, gold columns, quality checks, IAM actions and EMR settings checked against the source files |
| Secrets and IDs | Search of every new or changed doc for the account ID, the EMR application ID, the token and the email address: none found |
| Rendering | `architecture.png` and the dashboard images opened and checked for overflowing or overlapping text |

## 5. Known Limitations and Next Steps

- **Quality markers for January:** all 31 days are published. 30 of them came from one manual `nyc311_quality` run (runbook: "Re-run the quality gate"): 30/30 passed all 7 checks in about 2 minutes.
- **Alerts** go to CloudWatch logs only. Next: a metric filter on `NYC311_ALERT` and an SNS topic.
- **Terraform state** is local. A team would move it to S3 with locking.
- **Running cost:** MWAA and NAT bill hourly until `terraform destroy`.

## 6. Interview Preparation

1. Walk through the architecture diagram from API to published day.
2. Why does the pipeline keep no watermark or state table?
3. Why is the day a New York day, and where is that enforced?
4. How does dynamic partition overwrite make re-runs idempotent?
5. Why backfill only the ingest DAG?
6. Why do downstream DAGs read dates from the asset event?
7. Why is EMR limited to one job at a time?
8. How does the 7-day rolling average stay correct when days are backfilled out of order?
9. What does each IAM role allow, and what does it deliberately not allow?
10. How is the Socrata token kept out of the repo and logs?
11. What does the quality gate check, and why fixed row limits?
12. Why a ready marker instead of moving files?
13. How would you find and debug a failed EMR job?
14. What would you change to run this for a team?
15. What does it cost to leave this running, and what costs nothing when idle?

## Change Log

| What | Why |
|---|---|
| `README.md` (rewritten) | Assignment §11 |
| `docs/architecture.png`, `scripts/draw_architecture.py` (new) | Assignment §12 |
| `docs/design.md` (filled) | State, partition, backfill and quality decisions |
| `docs/runbook.md` (new) | Operations |
| `infra/emr_serverless.md`, `infra/iam.md` (filled) | EMR and IAM details |
| `sample_output/README.md` (new) | Schemas and sample rows |
