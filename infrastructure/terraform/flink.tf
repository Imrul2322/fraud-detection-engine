# ── S3 bucket for Flink application JAR / ZIP artifacts ──────────────────────
resource "aws_s3_bucket" "app_artifacts" {
  bucket = "${local.prefix}-app-artifacts-${data.aws_caller_identity.current.account_id}"
}

resource "aws_s3_bucket_versioning" "app_artifacts" {
  bucket = aws_s3_bucket.app_artifacts.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "app_artifacts" {
  bucket = aws_s3_bucket.app_artifacts.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.kinesis.arn
    }
  }
}

resource "aws_s3_bucket_public_access_block" "app_artifacts" {
  bucket                  = aws_s3_bucket.app_artifacts.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Upload the Flink Python application package
resource "aws_s3_object" "flink_app_zip" {
  bucket = aws_s3_bucket.app_artifacts.id
  key    = "flink-app/fraud_detection_app.zip"
  source = "${path.module}/../../flink_app/dist/fraud_detection_app.zip"
  etag   = filemd5("${path.module}/../../flink_app/dist/fraud_detection_app.zip")
}

data "aws_caller_identity" "current" {}

# ── CloudWatch log group for Flink ────────────────────────────────────────────
resource "aws_cloudwatch_log_group" "flink" {
  name              = "/aws/kinesis-analytics/${local.prefix}-flink"
  retention_in_days = 30
}

resource "aws_cloudwatch_log_stream" "flink" {
  name           = "flink-app-stream"
  log_group_name = aws_cloudwatch_log_group.flink.name
}

# ── Managed Apache Flink application ─────────────────────────────────────────
resource "aws_kinesisanalyticsv2_application" "fraud_detection" {
  name                   = "${local.prefix}-flink-app"
  runtime_environment    = "FLINK-1_18"
  service_execution_role = aws_iam_role.flink_app.arn

  application_configuration {
    application_code_configuration {
      code_content_type = "ZIPFILE"

      code_content {
        s3_content_location {
          bucket_arn = aws_s3_bucket.app_artifacts.arn
          file_key   = aws_s3_object.flink_app_zip.key
        }
      }
    }

    flink_application_configuration {
      checkpoint_configuration {
        configuration_type          = "CUSTOM"
        checkpointing_enabled       = true
        checkpoint_interval         = 60000  # 60 seconds
        min_pause_between_checkpoints = 5000 # 5 seconds
      }

      monitoring_configuration {
        configuration_type = "CUSTOM"
        log_level          = "INFO"
        metrics_level      = "TASK"
      }

      parallelism_configuration {
        configuration_type   = "CUSTOM"
        auto_scaling_enabled = true
        parallelism          = var.flink_parallelism
        parallelism_per_kpu  = 1
      }
    }

    environment_properties {
      property_group {
        property_group_id = "FlinkApplicationProperties"
        property_map = {
          "InputStreamName"        = aws_kinesis_stream.transactions.name
          "FraudAlertStreamName"   = aws_kinesis_stream.fraud_alerts.name
          "EnrichedStreamName"     = aws_kinesis_stream.enriched_events.name
          "CustomerProfileTable"   = aws_dynamodb_table.customer_profiles.name
          "TransactionHistoryTable"= aws_dynamodb_table.transaction_history.name
          "SageMakerEndpointName"  = "${local.prefix}-fraud-model"
          "FraudScoreThreshold"    = tostring(var.fraud_score_threshold)
          "AWSRegion"              = var.aws_region
        }
      }
    }
  }

  cloud_watch_logging_options {
    log_stream_arn = aws_cloudwatch_log_stream.flink.arn
  }
}

output "flink_app_name" {
  value = aws_kinesisanalyticsv2_application.fraud_detection.name
}
