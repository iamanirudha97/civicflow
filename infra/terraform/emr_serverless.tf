resource "aws_emrserverless_application" "spark" {
  name          = "civicflow-spark"
  release_label = "emr-spark-8.0.0" # Spark 4.0.2, same as local
  type          = "spark"
  architecture  = "ARM64" # Graviton: about 20% cheaper; PySpark here has no native dependencies

  # No pre-initialized capacity: workers start per job and bill only while running.
  auto_start_configuration {
    enabled = true
  }

  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 15
  }

  # Hard ceiling across all running jobs, so a misconfigured job cannot scale up the bill.
  maximum_capacity {
    cpu    = "8 vCPU"
    memory = "32 GB"
  }

  # AWS adds this block with these defaults; declaring it stops a
  # permanent "1 to change" in every plan.
  scheduler_configuration {
    max_concurrent_runs   = 15
    queue_timeout_minutes = 360
  }

  # Default log location for every job run, whoever submits it.
  monitoring_configuration {
    s3_monitoring_configuration {
      log_uri = "s3://${aws_s3_bucket.data.bucket}/nyc311/logs/"
    }
  }

  tags = {
    Name = "civicflow-spark"
  }
}
