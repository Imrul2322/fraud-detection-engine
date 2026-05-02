# ── SageMaker model (artifact uploaded by ml_model/deploy.py) ────────────────
resource "aws_sagemaker_model" "fraud_detector" {
  name               = "${local.prefix}-fraud-model"
  execution_role_arn = aws_iam_role.sagemaker.arn

  # Multi-container setup: XGBoost (supervised) + Autoencoder (unsupervised)
  # running as a serial inference pipeline
  inference_execution_config {
    mode = "Serial"
  }

  container {
    image          = "${data.aws_caller_identity.current.account_id}.dkr.ecr.${var.aws_region}.amazonaws.com/fraud-xgboost:latest"
    model_data_url = "s3://${aws_s3_bucket.app_artifacts.id}/models/xgboost/model.tar.gz"
    environment = {
      SAGEMAKER_PROGRAM         = "inference.py"
      SAGEMAKER_SUBMIT_DIRECTORY = "/opt/ml/code"
    }
  }

  container {
    image          = "${data.aws_caller_identity.current.account_id}.dkr.ecr.${var.aws_region}.amazonaws.com/fraud-autoencoder:latest"
    model_data_url = "s3://${aws_s3_bucket.app_artifacts.id}/models/autoencoder/model.tar.gz"
    environment = {
      SAGEMAKER_PROGRAM         = "inference.py"
      SAGEMAKER_SUBMIT_DIRECTORY = "/opt/ml/code"
    }
  }
}

# ── Endpoint configuration (blue/green ready) ─────────────────────────────────
resource "aws_sagemaker_endpoint_configuration" "fraud_detector" {
  name = "${local.prefix}-fraud-model-config"

  production_variants {
    variant_name           = "primary"
    model_name             = aws_sagemaker_model.fraud_detector.name
    instance_type          = var.sagemaker_instance_type
    initial_instance_count = var.sagemaker_instance_count
    initial_variant_weight = 1.0
  }

  data_capture_config {
    enable_capture              = true
    initial_sampling_percentage = 10
    destination_s3_uri          = "s3://${aws_s3_bucket.app_artifacts.id}/sagemaker-capture/"

    capture_options {
      capture_mode = "Input"
    }
    capture_options {
      capture_mode = "Output"
    }

    capture_content_type_header {
      json_content_types = ["application/json"]
    }
  }
}

# ── Live endpoint ─────────────────────────────────────────────────────────────
resource "aws_sagemaker_endpoint" "fraud_detector" {
  name                 = "${local.prefix}-fraud-model"
  endpoint_config_name = aws_sagemaker_endpoint_configuration.fraud_detector.name

  deployment_config {
    blue_green_update_policy {
      traffic_routing_configuration {
        type                     = "LINEAR"
        wait_interval_in_seconds = 300
        linear_step_size {
          type  = "CAPACITY_PERCENT"
          value = 25
        }
      }
      termination_wait_in_seconds = 600
    }
  }
}

# ── Auto-scaling ──────────────────────────────────────────────────────────────
resource "aws_appautoscaling_target" "sagemaker" {
  max_capacity       = 10
  min_capacity       = var.sagemaker_instance_count
  resource_id        = "endpoint/${aws_sagemaker_endpoint.fraud_detector.name}/variant/primary"
  scalable_dimension = "sagemaker:variant:DesiredInstanceCount"
  service_namespace  = "sagemaker"
}

resource "aws_appautoscaling_policy" "sagemaker_invocations" {
  name               = "${local.prefix}-sagemaker-invocations-scaling"
  policy_type        = "TargetTrackingScaling"
  resource_id        = aws_appautoscaling_target.sagemaker.resource_id
  scalable_dimension = aws_appautoscaling_target.sagemaker.scalable_dimension
  service_namespace  = aws_appautoscaling_target.sagemaker.service_namespace

  target_tracking_scaling_policy_configuration {
    target_value       = 1000.0 # invocations per instance per minute
    scale_in_cooldown  = 300
    scale_out_cooldown = 60

    predefined_metric_specification {
      predefined_metric_type = "SageMakerVariantInvocationsPerInstance"
    }
  }
}

output "sagemaker_endpoint_name" {
  value = aws_sagemaker_endpoint.fraud_detector.name
}
