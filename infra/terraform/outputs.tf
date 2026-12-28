output "data_bucket_name" {
  description = "S3 bucket for NYC 311 datasets"
  value       = aws_s3_bucket.data.bucket
}

output "emr_application_id" {
  description = "EMR Serverless application ID (Airflow Variable emrs_application_id)"
  value       = aws_emrserverless_application.spark.id
}

output "artifacts_bucket_name" {
  description = "S3 bucket for deployment artifacts"
  value       = aws_s3_bucket.artifacts.bucket
}
output "emr_job_role_arn" {
  description = "EMR Serverless job execution role (Variable nyc311_emr.job_role_arn)"
  value       = aws_iam_role.emr_execution.arn
}

output "mwaa_environment_name" {
  description = "MWAA environment name"
  value       = aws_mwaa_environment.main.name
}

output "mwaa_webserver_url" {
  description = "Airflow UI host"
  value       = aws_mwaa_environment.main.webserver_url
}
