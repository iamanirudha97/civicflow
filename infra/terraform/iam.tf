resource "aws_iam_role" "mwaa_execution" {
  name = "civicflow-mwaa-execution-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Effect = "Allow"

        Principal = {
          Service = [
            "airflow.amazonaws.com",
            "airflow-env.amazonaws.com"
          ]
        }

        Action = "sts:AssumeRole"
      }
    ]
  })

  tags = {
    Name = "civicflow-mwaa-execution-role"
  }
}


resource "aws_iam_role" "emr_execution" {
  name = "civicflow-emr-execution-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Effect = "Allow"

        Principal = {
          Service = "emr-serverless.amazonaws.com"
        }

        Action = "sts:AssumeRole"
      }
    ]
  })

  tags = {
    Name = "civicflow-emr-execution-role"
  }
}


resource "aws_iam_role_policy" "mwaa_runtime" {
  name = "civicflow-mwaa-runtime-policy"
  role = aws_iam_role.mwaa_execution.id

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Sid    = "ReadDeploymentArtifacts"
        Effect = "Allow"

        Action = [
          "s3:GetObject*",
          "s3:GetBucket*",
          "s3:List*"
        ]

        Resource = [
          aws_s3_bucket.artifacts.arn,
          "${aws_s3_bucket.artifacts.arn}/*"
        ]
      },
      {
        Sid    = "ListDataBucket"
        Effect = "Allow"

        Action = [
          "s3:ListBucket",
          "s3:GetBucketLocation"
        ]

        Resource = aws_s3_bucket.data.arn
      },
      {
        Sid    = "ManageRawData"
        Effect = "Allow"

        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject"
        ]

        Resource = "${aws_s3_bucket.data.arn}/nyc311/raw/*"
      },
      {
        # nyc311_quality reads the day's curated and gold partitions.
        Sid    = "ReadProcessedData"
        Effect = "Allow"

        Action = [
          "s3:GetObject"
        ]

        Resource = [
          "${aws_s3_bucket.data.arn}/nyc311/curated/*",
          "${aws_s3_bucket.data.arn}/nyc311/gold/*"
        ]
      },
      {
        # nyc311_quality writes or removes each day's _READY.json marker.
        Sid    = "PublishReadyMarkers"
        Effect = "Allow"

        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject"
        ]

        Resource = "${aws_s3_bucket.data.arn}/nyc311/published/*"
      },
      {
        Sid      = "CheckPublicAccessBlock"
        Effect   = "Allow"
        Action   = "s3:GetAccountPublicAccessBlock"
        Resource = "*"
      },
      {
        Sid    = "ManageMWAALogs"
        Effect = "Allow"

        Action = [
          "logs:CreateLogGroup",
          "logs:CreateLogStream",
          "logs:PutLogEvents",
          "logs:GetLogEvents",
          "logs:GetLogRecord",
          "logs:GetLogGroupFields",
          "logs:GetQueryResults",
          "logs:DescribeLogStreams"
        ]

        Resource = "arn:aws:logs:us-east-1:${data.aws_caller_identity.current.account_id}:log-group:airflow-civicflow-*"
      },
      {
        Sid      = "DescribeLogGroups"
        Effect   = "Allow"
        Action   = "logs:DescribeLogGroups"
        Resource = "*"
      },
      {
        Sid      = "PublishCloudWatchMetrics"
        Effect   = "Allow"
        Action   = "cloudwatch:PutMetricData"
        Resource = "*"
      },
      {
        Sid      = "PublishAirflowMetrics"
        Effect   = "Allow"
        Action   = "airflow:PublishMetrics"
        Resource = "arn:aws:airflow:us-east-1:${data.aws_caller_identity.current.account_id}:environment/civicflow"
      },
      {
        Sid    = "ManageCeleryQueue"
        Effect = "Allow"

        Action = [
          "sqs:ChangeMessageVisibility",
          "sqs:DeleteMessage",
          "sqs:GetQueueAttributes",
          "sqs:GetQueueUrl",
          "sqs:ReceiveMessage",
          "sqs:SendMessage"
        ]

        Resource = "arn:aws:sqs:us-east-1:*:airflow-celery-*"
      },
      {
        Sid    = "AllowSQSEncryption"
        Effect = "Allow"

        Action = [
          "kms:Decrypt",
          "kms:DescribeKey",
          "kms:GenerateDataKey*",
          "kms:Encrypt"
        ]

        NotResource = "arn:aws:kms:*:${data.aws_caller_identity.current.account_id}:key/*"

        Condition = {
          StringLike = {
            "kms:ViaService" = "sqs.us-east-1.amazonaws.com"
          }
        }
      }
    ]
  })
}


resource "aws_iam_role_policy" "mwaa_emr" {
  name = "civicflow-mwaa-emr-policy"
  role = aws_iam_role.mwaa_execution.id

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Sid    = "ManageEMRServerlessJobs"
        Effect = "Allow"

        Action = [
          "emr-serverless:StartJobRun",
          "emr-serverless:GetJobRun",
          "emr-serverless:CancelJobRun",
          "emr-serverless:GetApplication",
          "emr-serverless:StartApplication"
        ]

        Resource = [
          "arn:aws:emr-serverless:us-east-1:${data.aws_caller_identity.current.account_id}:/applications/*"
        ]
      },
      {
        Sid      = "PassEMRExecutionRole"
        Effect   = "Allow"
        Action   = "iam:PassRole"
        Resource = aws_iam_role.emr_execution.arn

        Condition = {
          StringEquals = {
            "iam:PassedToService" = "emr-serverless.amazonaws.com"
          }
        }
      }
    ]
  })
}

resource "aws_iam_role_policy" "emr_runtime" {
  name = "civicflow-emr-runtime-policy"
  role = aws_iam_role.emr_execution.id

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Sid    = "ListBuckets"
        Effect = "Allow"

        Action = [
          "s3:ListBucket",
          "s3:GetBucketLocation"
        ]

        Resource = [
          aws_s3_bucket.data.arn,
          aws_s3_bucket.artifacts.arn
        ]
      },
      {
        Sid    = "ReadSparkScripts"
        Effect = "Allow"

        Action = [
          "s3:GetObject"
        ]

        Resource = "${aws_s3_bucket.artifacts.arn}/spark/*"
      },
      {
        Sid    = "WriteJobLogs"
        Effect = "Allow"

        Action = [
          "s3:PutObject",
          "s3:GetObject"
        ]

        Resource = "${aws_s3_bucket.data.arn}/nyc311/logs/*"
      },
      {
        Sid    = "ReadRawData"
        Effect = "Allow"

        Action = [
          "s3:GetObject"
        ]

        Resource = "${aws_s3_bucket.data.arn}/nyc311/raw/*"
      },
      {
        Sid    = "ManageProcessedData"
        Effect = "Allow"

        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:AbortMultipartUpload",
          "s3:ListMultipartUploadParts"
        ]

        Resource = [
          "${aws_s3_bucket.data.arn}/nyc311/curated/*",
          "${aws_s3_bucket.data.arn}/nyc311/gold/*"
        ]
      },
      {
        Sid    = "ListMultipartUploads"
        Effect = "Allow"

        Action = [
          "s3:ListBucketMultipartUploads"
        ]

        Resource = aws_s3_bucket.data.arn
      }
    ]
  })
}