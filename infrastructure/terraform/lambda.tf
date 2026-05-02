# ── Lambda deployment package (built by scripts/build_lambda.sh) ──────────────
data "archive_file" "lambda_fraud_response" {
  type        = "zip"
  source_dir  = "${path.module}/../../lambda_function"
  output_path = "${path.module}/../../lambda_function/dist/fraud_response.zip"
  excludes    = ["dist", "__pycache__", "*.pyc", "tests"]
}

resource "aws_s3_object" "lambda_zip" {
  bucket = aws_s3_bucket.app_artifacts.id
  key    = "lambda/fraud_response.zip"
  source = data.archive_file.lambda_fraud_response.output_path
  etag   = data.archive_file.lambda_fraud_response.output_md5
}

# ── CloudWatch log group ───────────────────────────────────────────────────────
resource "aws_cloudwatch_log_group" "lambda_fraud_response" {
  name              = "/aws/lambda/${local.prefix}-fraud-response"
  retention_in_days = 30
}

# ── Lambda function ────────────────────────────────────────────────────────────
resource "aws_lambda_function" "fraud_response" {
  function_name = "${local.prefix}-fraud-response"
  role          = aws_iam_role.lambda_fraud_response.arn
  runtime       = "python3.12"
  handler       = "fraud_response.handler"

  s3_bucket        = aws_s3_bucket.app_artifacts.id
  s3_key           = aws_s3_object.lambda_zip.key
  source_code_hash = data.archive_file.lambda_fraud_response.output_base64sha256

  memory_size = var.lambda_memory_mb
  timeout     = var.lambda_timeout_seconds

  environment {
    variables = {
      SNS_TOPIC_ARN          = aws_sns_topic.fraud_alerts.arn
      FRAUD_DECISIONS_TABLE  = aws_dynamodb_table.fraud_decisions.name
      FRAUD_SCORE_THRESHOLD  = tostring(var.fraud_score_threshold)
      ENVIRONMENT            = var.environment
      LOG_LEVEL              = var.environment == "prod" ? "WARNING" : "DEBUG"
    }
  }

  reserved_concurrent_executions = 100

  tracing_config {
    mode = "Active" # AWS X-Ray
  }

  depends_on = [aws_cloudwatch_log_group.lambda_fraud_response]
}

# ── Kinesis → Lambda event source mapping ────────────────────────────────────
resource "aws_lambda_event_source_mapping" "fraud_alerts_to_lambda" {
  event_source_arn              = aws_kinesis_stream.fraud_alerts.arn
  function_name                 = aws_lambda_function.fraud_response.arn
  starting_position             = "LATEST"
  batch_size                    = 100
  maximum_batching_window_in_seconds = 5

  # Bisect failing batches so one bad record doesn't block the entire shard
  bisect_batch_on_function_error = true
  maximum_retry_attempts         = 3

  destination_config {
    on_failure {
      destination_arn = aws_sqs_queue.lambda_dlq.arn
    }
  }
}

# ── DLQ for failed Lambda invocations ─────────────────────────────────────────
resource "aws_sqs_queue" "lambda_dlq" {
  name                      = "${local.prefix}-fraud-response-dlq"
  message_retention_seconds = 1209600 # 14 days
  kms_master_key_id         = "alias/aws/sqs"
}

# ── Lambda auto-scaling (provisioned concurrency) ─────────────────────────────
resource "aws_lambda_alias" "prod" {
  name             = "prod"
  function_name    = aws_lambda_function.fraud_response.function_name
  function_version = aws_lambda_function.fraud_response.version
}

resource "aws_appautoscaling_target" "lambda" {
  max_capacity       = 50
  min_capacity       = 5
  resource_id        = "function:${aws_lambda_function.fraud_response.function_name}:prod"
  scalable_dimension = "lambda:function:ProvisionedConcurrency"
  service_namespace  = "lambda"
}

resource "aws_appautoscaling_policy" "lambda_utilization" {
  name               = "${local.prefix}-lambda-concurrency-scaling"
  policy_type        = "TargetTrackingScaling"
  resource_id        = aws_appautoscaling_target.lambda.resource_id
  scalable_dimension = aws_appautoscaling_target.lambda.scalable_dimension
  service_namespace  = aws_appautoscaling_target.lambda.service_namespace

  target_tracking_scaling_policy_configuration {
    target_value       = 0.7 # scale at 70 % utilization of provisioned concurrency
    scale_in_cooldown  = 300
    scale_out_cooldown = 60

    predefined_metric_specification {
      predefined_metric_type = "LambdaProvisionedConcurrencyUtilization"
    }
  }
}

output "lambda_function_name" {
  value = aws_lambda_function.fraud_response.function_name
}
