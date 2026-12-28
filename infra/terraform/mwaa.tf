# requirements.txt is environment configuration, so Terraform uploads it and
# pins its S3 version: changing the file updates the environment on apply.
resource "aws_s3_object" "mwaa_requirements" {
  bucket = aws_s3_bucket.artifacts.id
  key    = "requirements.txt"
  source = "${path.module}/../../mwaa/requirements.txt"
  etag   = filemd5("${path.module}/../../mwaa/requirements.txt")

  depends_on = [aws_s3_bucket_versioning.artifacts]
}

resource "aws_mwaa_environment" "main" {
  # The name must stay "civicflow": the execution role's log and metric
  # permissions are scoped to airflow-civicflow-* / environment/civicflow.
  name            = "civicflow"
  airflow_version = "3.3.1"

  # Smallest class: 1 vCPU / 3 GB, scheduler and worker in one container,
  # 3 concurrent tasks. Enough because the EMR wait is deferred (it runs in
  # the triggerer, not a task slot).
  environment_class = "mw1.micro"
  min_workers       = 1
  max_workers       = 1

  execution_role_arn = aws_iam_role.mwaa_execution.arn

  source_bucket_arn              = aws_s3_bucket.artifacts.arn
  dag_s3_path                    = "dags/"
  requirements_s3_path           = aws_s3_object.mwaa_requirements.key
  requirements_s3_object_version = aws_s3_object.mwaa_requirements.version_id

  # UI reachable over the internet, sign-in through IAM.
  webserver_access_mode = "PUBLIC_ONLY"

  network_configuration {
    security_group_ids = [aws_security_group.mwaa.id]
    subnet_ids         = aws_subnet.private[*].id
  }

  logging_configuration {
    task_logs {
      enabled   = true
      log_level = "INFO"
    }
    scheduler_logs {
      enabled   = true
      log_level = "WARNING"
    }
    dag_processing_logs {
      enabled   = true
      log_level = "WARNING"
    }
    webserver_logs {
      enabled   = true
      log_level = "WARNING"
    }
    worker_logs {
      enabled   = true
      log_level = "WARNING"
    }
  }

  # MWAA needs the NAT route to reach PyPI and the SODA API from day one.
  depends_on = [aws_route.private_internet]

  tags = {
    Name = "civicflow-mwaa"
  }
}
