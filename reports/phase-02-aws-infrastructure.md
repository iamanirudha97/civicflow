# Phase 2 — AWS Infrastructure Foundation

**Project:** CivicFlow  
**Status:** Completed  
**AWS Region:** us-east-1

## 1. Objective

Provision a secure, reproducible AWS infrastructure foundation for the NYC 311 data engineering pipeline using Terraform.

## 2. Engineering Decisions

| Decision | Rationale |
|---|---|
| Terraform | Declarative and reproducible infrastructure management. |
| IAM Identity Center (SSO) | Temporary credentials instead of permanent AWS access keys. |
| Separate developer identity | Separate infrastructure management from service execution. |
| Two S3 buckets | Isolate pipeline data from deployment artifacts. |
| Artifact bucket versioning | Support MWAA requirements and deployment recovery. |
| Block public S3 access | Prevent unintended public exposure. |
| Dedicated VPC | Isolate project networking. |
| Two availability zones | Support MWAA availability requirements. |
| Public and private subnets | Separate internet-facing networking infrastructure from workloads. |
| Separate execution roles | Enforce separation of responsibilities between MWAA and EMR. |
| Deferred NAT gateways | Avoid unnecessary hourly charges during local development. |
| Local Terraform state | Simplify initial infrastructure development. |

## 3. Network Configuration

| Component | Configuration |
|---|---|
| VPC | 10.0.0.0/16 |
| Public subnet 1 | 10.0.1.0/24 — us-east-1a |
| Public subnet 2 | 10.0.2.0/24 — us-east-1b |
| Private subnet 1 | 10.0.3.0/24 — us-east-1a |
| Private subnet 2 | 10.0.4.0/24 — us-east-1b |
| Internet gateway | Attached to VPC |
| Public route table | Default route through internet gateway |
| Private route tables | Separate route table per private subnet |
| MWAA security group | Self-referencing inbound rule and unrestricted outbound traffic |

## 4. IAM Architecture

### MWAA Execution Role

- Read deployment artifacts.
- Read, write and delete raw NYC 311 data.
- Publish logs and metrics.
- Communicate with managed SQS queues.
- Access KMS for SQS encryption.
- Submit and monitor EMR Serverless jobs.
- Pass the designated EMR execution role.

### EMR Serverless Execution Role

- Read PySpark scripts.
- Read raw data without modification privileges.
- Read, write and delete curated and gold datasets.
- Support multipart S3 uploads.

## 5. Infrastructure Validation

| Validation | Result |
|---|---|
| Managed Terraform resources | 26 |
| Terraform data sources | 2 |
| Total state entries | 28 |
| Missing expected resources | 0 |
| Pending Terraform additions | 0 |
| Pending Terraform modifications | 0 |
| Pending Terraform deletions | 0 |
| Detected infrastructure drift | None |
| Terraform state excluded from Git | Verified |
| Terraform provider cache excluded from Git | Verified |

## 6. Known Limitations

- Terraform state is stored locally without remote state locking.
- Private subnets do not yet have outbound internet connectivity.
- Developer S3 and VPC permissions are broader than strict least privilege.
- EMR application permissions are wildcard-scoped within the account and region.
- Bucket listing permissions are not restricted by prefix.
- IAM runtime permissions require functional validation during cloud deployment.
- The MWAA runtime policy assumes AWS-owned encryption and an environment named civicflow.

## 7. Deferred Implementation

The following components will be provisioned during Phase 6:

- NAT gateway infrastructure.
- Amazon MWAA environment.
- EMR Serverless application.
- Additional deployment permissions.
- EMR logging configuration.
- Cloud runtime validation.

## 8. Conclusion

The AWS infrastructure foundation has been provisioned successfully. Terraform reports no pending infrastructure changes. The project is ready for local Airflow development and S3 integration.