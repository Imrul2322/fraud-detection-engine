variable "aws_region" {
  description = "AWS region for all resources"
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)"
  type        = string
  default     = "prod"
}

variable "project_name" {
  description = "Project identifier prefix for all resource names"
  type        = string
  default     = "fraud-detection"
}

variable "kinesis_shard_count" {
  description = "Number of shards for the transaction input stream"
  type        = number
  default     = 4
}

variable "kinesis_retention_hours" {
  description = "Data retention period in hours for Kinesis streams"
  type        = number
  default     = 24
}

variable "flink_parallelism" {
  description = "Default parallelism for the Flink application"
  type        = number
  default     = 4
}

variable "sagemaker_instance_type" {
  description = "ML inference endpoint instance type"
  type        = string
  default     = "ml.m5.xlarge"
}

variable "sagemaker_instance_count" {
  description = "Number of instances behind the SageMaker endpoint"
  type        = number
  default     = 2
}

variable "fraud_score_threshold" {
  description = "Probability score above which a transaction is flagged as fraudulent"
  type        = number
  default     = 0.85
}

variable "alert_email" {
  description = "Email address for fraud analyst SNS notifications"
  type        = string
}

variable "dynamodb_read_capacity" {
  type    = number
  default = 100
}

variable "dynamodb_write_capacity" {
  type    = number
  default = 50
}

variable "lambda_memory_mb" {
  type    = number
  default = 512
}

variable "lambda_timeout_seconds" {
  type    = number
  default = 30
}
