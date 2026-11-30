output "data_bucket_name" {
  description = "S3 bucket for NYC 311 datasets"
  value       = aws_s3_bucket.data.bucket
}

output "artifacts_bucket_name" {
  description = "S3 bucket for deployment artifacts"
  value       = aws_s3_bucket.artifacts.bucket
}