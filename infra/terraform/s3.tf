data "aws_caller_identity" "current" {}

resource "aws_s3_bucket" "data" {
  bucket = "civicflow-data-${data.aws_caller_identity.current.account_id}"

  tags = {
    Name = "CivicFlow Data Lake"
  }
}

resource "aws_s3_bucket" "artifacts" {
  bucket = "civicflow-artifacts-${data.aws_caller_identity.current.account_id}"

  tags = {
    Name = "CivicFlow Deployment Artifacts"
  }
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket = aws_s3_bucket.data.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_public_access_block" "artifacts" {
  bucket = aws_s3_bucket.artifacts.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "artifacts" {
  bucket = aws_s3_bucket.artifacts.id

  versioning_configuration {
    status = "Enabled"
  }
}