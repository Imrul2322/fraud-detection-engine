# ── Raw transaction ingestion stream ──────────────────────────────────────────
resource "aws_kinesis_stream" "transactions" {
  name             = "${local.prefix}-transactions"
  shard_count      = var.kinesis_shard_count
  retention_period = var.kinesis_retention_hours

  # Server-side encryption with AWS-managed CMK
  encryption_type = "KMS"
  kms_key_id      = aws_kms_key.kinesis.id

  shard_level_metrics = [
    "IncomingBytes",
    "IncomingRecords",
    "OutgoingBytes",
    "OutgoingRecords",
    "WriteProvisionedThroughputExceeded",
    "ReadProvisionedThroughputExceeded",
    "IteratorAgeMilliseconds",
  ]

  stream_mode_details {
    # ON_DEMAND removes capacity planning — switch to PROVISIONED if cost-optimizing
    stream_mode = "ON_DEMAND"
  }
}

# ── Fraud-alert output stream (consumed by Lambda) ────────────────────────────
resource "aws_kinesis_stream" "fraud_alerts" {
  name             = "${local.prefix}-fraud-alerts"
  shard_count      = 2
  retention_period = 48

  encryption_type = "KMS"
  kms_key_id      = aws_kms_key.kinesis.id

  stream_mode_details {
    stream_mode = "ON_DEMAND"
  }
}

# ── Enriched-events stream (DLQ / audit trail) ────────────────────────────────
resource "aws_kinesis_stream" "enriched_events" {
  name             = "${local.prefix}-enriched-events"
  shard_count      = 2
  retention_period = 72

  encryption_type = "KMS"
  kms_key_id      = aws_kms_key.kinesis.id

  stream_mode_details {
    stream_mode = "ON_DEMAND"
  }
}

# ── KMS key for Kinesis encryption ────────────────────────────────────────────
resource "aws_kms_key" "kinesis" {
  description             = "CMK for ${local.prefix} Kinesis streams"
  deletion_window_in_days = 30
  enable_key_rotation     = true
}

resource "aws_kms_alias" "kinesis" {
  name          = "alias/${local.prefix}-kinesis"
  target_key_id = aws_kms_key.kinesis.key_id
}

# ── CloudWatch alarms ─────────────────────────────────────────────────────────
resource "aws_cloudwatch_metric_alarm" "iterator_age" {
  alarm_name          = "${local.prefix}-high-iterator-age"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "GetRecords.IteratorAgeMilliseconds"
  namespace           = "AWS/Kinesis"
  period              = 60
  statistic           = "Maximum"
  threshold           = 60000 # 60 seconds — indicates processing lag
  alarm_description   = "Flink consumer falling behind real-time"
  alarm_actions       = [aws_sns_topic.fraud_alerts.arn]

  dimensions = {
    StreamName = aws_kinesis_stream.transactions.name
  }
}

resource "aws_cloudwatch_metric_alarm" "write_throttle" {
  alarm_name          = "${local.prefix}-write-throttle"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "WriteProvisionedThroughputExceeded"
  namespace           = "AWS/Kinesis"
  period              = 60
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "Kinesis write throttling detected — consider resharding"
  alarm_actions       = [aws_sns_topic.fraud_alerts.arn]

  dimensions = {
    StreamName = aws_kinesis_stream.transactions.name
  }
}

output "transaction_stream_arn" {
  value = aws_kinesis_stream.transactions.arn
}

output "fraud_alerts_stream_arn" {
  value = aws_kinesis_stream.fraud_alerts.arn
}
