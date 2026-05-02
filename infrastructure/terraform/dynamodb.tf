# ── Customer profile table (low-latency enrichment) ───────────────────────────
resource "aws_dynamodb_table" "customer_profiles" {
  name         = "${local.prefix}-customer-profiles"
  billing_mode = "PAY_PER_REQUEST" # auto-scales with traffic spikes

  hash_key = "user_id"

  attribute {
    name = "user_id"
    type = "S"
  }

  # Point-in-time recovery for compliance
  point_in_time_recovery {
    enabled = true
  }

  server_side_encryption {
    enabled     = true
    kms_key_arn = aws_kms_key.dynamodb.arn
  }

  # TTL not enabled — profiles are persistent; use a separate archival job if needed

  global_secondary_index {
    name            = "email-index"
    hash_key        = "email"
    projection_type = "INCLUDE"
    non_key_attributes = [
      "user_id",
      "risk_score_baseline",
      "avg_transaction_amount",
      "home_country",
    ]
  }

  attribute {
    name = "email"
    type = "S"
  }
}

# ── Transaction history table (velocity context) ──────────────────────────────
resource "aws_dynamodb_table" "transaction_history" {
  name         = "${local.prefix}-transaction-history"
  billing_mode = "PAY_PER_REQUEST"

  hash_key  = "user_id"
  range_key = "transaction_id"

  attribute {
    name = "user_id"
    type = "S"
  }

  attribute {
    name = "transaction_id"
    type = "S"
  }

  attribute {
    name = "event_time"
    type = "S"
  }

  global_secondary_index {
    name            = "user-time-index"
    hash_key        = "user_id"
    range_key       = "event_time"
    projection_type = "ALL"
  }

  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }

  point_in_time_recovery {
    enabled = true
  }

  server_side_encryption {
    enabled     = true
    kms_key_arn = aws_kms_key.dynamodb.arn
  }
}

# ── Fraud decisions table (audit log) ─────────────────────────────────────────
resource "aws_dynamodb_table" "fraud_decisions" {
  name         = "${local.prefix}-fraud-decisions"
  billing_mode = "PAY_PER_REQUEST"

  hash_key  = "transaction_id"
  range_key = "decision_timestamp"

  attribute {
    name = "transaction_id"
    type = "S"
  }

  attribute {
    name = "decision_timestamp"
    type = "S"
  }

  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }

  point_in_time_recovery {
    enabled = true
  }

  server_side_encryption {
    enabled     = true
    kms_key_arn = aws_kms_key.dynamodb.arn
  }
}

resource "aws_kms_key" "dynamodb" {
  description             = "CMK for ${local.prefix} DynamoDB tables"
  deletion_window_in_days = 30
  enable_key_rotation     = true
}

resource "aws_kms_alias" "dynamodb" {
  name          = "alias/${local.prefix}-dynamodb"
  target_key_id = aws_kms_key.dynamodb.key_id
}

output "customer_profiles_table_name" {
  value = aws_dynamodb_table.customer_profiles.name
}

output "transaction_history_table_name" {
  value = aws_dynamodb_table.transaction_history.name
}
