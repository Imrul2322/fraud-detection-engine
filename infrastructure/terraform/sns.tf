# ── SNS topic for fraud analyst notifications ─────────────────────────────────
resource "aws_sns_topic" "fraud_alerts" {
  name              = "${local.prefix}-fraud-alerts"
  kms_master_key_id = aws_kms_key.sns.id

  delivery_policy = jsonencode({
    http = {
      defaultHealthyRetryPolicy = {
        minDelayTarget     = 1
        maxDelayTarget     = 5
        numRetries         = 3
        backoffFunction    = "exponential"
      }
      disableSubscriptionOverrides = false
    }
  })
}

resource "aws_sns_topic_subscription" "analyst_email" {
  topic_arn = aws_sns_topic.fraud_alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# ── Operational alerts topic (CloudWatch alarms → ops team) ───────────────────
resource "aws_sns_topic" "operational_alerts" {
  name              = "${local.prefix}-operational-alerts"
  kms_master_key_id = aws_kms_key.sns.id
}

resource "aws_sns_topic_subscription" "ops_email" {
  topic_arn = aws_sns_topic.operational_alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

resource "aws_kms_key" "sns" {
  description             = "CMK for ${local.prefix} SNS topics"
  deletion_window_in_days = 30
  enable_key_rotation     = true

  # Allow CloudWatch to publish encrypted messages
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "Enable IAM User Permissions"
        Effect = "Allow"
        Principal = { AWS = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root" }
        Action = "kms:*"
        Resource = "*"
      },
      {
        Sid    = "AllowCloudWatchServices"
        Effect = "Allow"
        Principal = { Service = "cloudwatch.amazonaws.com" }
        Action = ["kms:Decrypt", "kms:GenerateDataKey*"]
        Resource = "*"
      }
    ]
  })
}

resource "aws_kms_alias" "sns" {
  name          = "alias/${local.prefix}-sns"
  target_key_id = aws_kms_key.sns.key_id
}

# ── Topic policy (allow Lambda to publish) ────────────────────────────────────
resource "aws_sns_topic_policy" "fraud_alerts" {
  arn = aws_sns_topic.fraud_alerts.arn

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "AllowLambdaPublish"
        Effect = "Allow"
        Principal = { AWS = aws_iam_role.lambda_fraud_response.arn }
        Action   = "SNS:Publish"
        Resource = aws_sns_topic.fraud_alerts.arn
      },
      {
        Sid    = "AllowCloudWatchPublish"
        Effect = "Allow"
        Principal = { Service = "cloudwatch.amazonaws.com" }
        Action   = "SNS:Publish"
        Resource = aws_sns_topic.fraud_alerts.arn
      }
    ]
  })
}

output "fraud_alerts_sns_arn" {
  value = aws_sns_topic.fraud_alerts.arn
}
