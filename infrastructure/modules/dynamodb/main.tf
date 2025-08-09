# DynamoDB Module for AWS Streaming Data Processing Demo

# DynamoDB Table for Streaming Results
resource "aws_dynamodb_table" "streaming_results" {
  name           = "${var.environment}-streaming-results"
  billing_mode   = var.billing_mode
  hash_key       = "partition_key"
  range_key      = "sort_key"

  # Conditional capacity settings for PROVISIONED mode
  read_capacity  = var.billing_mode == "PROVISIONED" ? var.read_capacity : null
  write_capacity = var.billing_mode == "PROVISIONED" ? var.write_capacity : null

  attribute {
    name = "partition_key"
    type = "S"
  }

  attribute {
    name = "sort_key"
    type = "S"
  }

  attribute {
    name = "timestamp"
    type = "N"
  }

  attribute {
    name = "event_type"
    type = "S"
  }

  # Global Secondary Index for querying by timestamp
  global_secondary_index {
    name            = "timestamp-index"
    hash_key        = "partition_key"
    range_key       = "timestamp"
    projection_type = "ALL"

    read_capacity  = var.billing_mode == "PROVISIONED" ? var.gsi_read_capacity : null
    write_capacity = var.billing_mode == "PROVISIONED" ? var.gsi_write_capacity : null
  }

  # Global Secondary Index for querying by event type
  global_secondary_index {
    name            = "event-type-index"
    hash_key        = "event_type"
    range_key       = "timestamp"
    projection_type = "ALL"

    read_capacity  = var.billing_mode == "PROVISIONED" ? var.gsi_read_capacity : null
    write_capacity = var.billing_mode == "PROVISIONED" ? var.gsi_write_capacity : null
  }

  # TTL configuration
  ttl {
    attribute_name = "ttl"
    enabled        = true
  }

  # Server-side encryption
  server_side_encryption {
    enabled     = var.enable_encryption
    kms_key_id  = var.enable_encryption ? aws_kms_key.dynamodb[0].arn : null
  }

  # Point-in-time recovery
  point_in_time_recovery {
    enabled = var.enable_point_in_time_recovery
  }

  # Streams configuration for change data capture
  stream_enabled   = var.enable_streams
  stream_view_type = var.enable_streams ? "NEW_AND_OLD_IMAGES" : null

  tags = {
    Name = "${var.environment}-streaming-results"
    Purpose = "Store processed streaming data"
  }
}

# DynamoDB Table for User Sessions
resource "aws_dynamodb_table" "user_sessions" {
  name           = "${var.environment}-user-sessions"
  billing_mode   = var.billing_mode
  hash_key       = "user_id"
  range_key      = "session_id"

  read_capacity  = var.billing_mode == "PROVISIONED" ? var.read_capacity : null
  write_capacity = var.billing_mode == "PROVISIONED" ? var.write_capacity : null

  attribute {
    name = "user_id"
    type = "S"
  }

  attribute {
    name = "session_id"
    type = "S"
  }

  attribute {
    name = "session_start_time"
    type = "N"
  }

  # Global Secondary Index for querying by session start time
  global_secondary_index {
    name            = "session-time-index"
    hash_key        = "user_id"
    range_key       = "session_start_time"
    projection_type = "ALL"

    read_capacity  = var.billing_mode == "PROVISIONED" ? var.gsi_read_capacity : null
    write_capacity = var.billing_mode == "PROVISIONED" ? var.gsi_write_capacity : null
  }

  ttl {
    attribute_name = "ttl"
    enabled        = true
  }

  server_side_encryption {
    enabled     = var.enable_encryption
    kms_key_id  = var.enable_encryption ? aws_kms_key.dynamodb[0].arn : null
  }

  point_in_time_recovery {
    enabled = var.enable_point_in_time_recovery
  }

  stream_enabled   = var.enable_streams
  stream_view_type = var.enable_streams ? "NEW_AND_OLD_IMAGES" : null

  tags = {
    Name = "${var.environment}-user-sessions"
    Purpose = "Store user session data"
  }
}

# DynamoDB Table for Aggregated Metrics
resource "aws_dynamodb_table" "metrics" {
  name           = "${var.environment}-metrics"
  billing_mode   = var.billing_mode
  hash_key       = "metric_name"
  range_key      = "time_bucket"

  read_capacity  = var.billing_mode == "PROVISIONED" ? var.read_capacity : null
  write_capacity = var.billing_mode == "PROVISIONED" ? var.write_capacity : null

  attribute {
    name = "metric_name"
    type = "S"
  }

  attribute {
    name = "time_bucket"
    type = "S"
  }

  attribute {
    name = "timestamp"
    type = "N"
  }

  # Global Secondary Index for time-based queries
  global_secondary_index {
    name            = "time-index"
    hash_key        = "metric_name"
    range_key       = "timestamp"
    projection_type = "ALL"

    read_capacity  = var.billing_mode == "PROVISIONED" ? var.gsi_read_capacity : null
    write_capacity = var.billing_mode == "PROVISIONED" ? var.gsi_write_capacity : null
  }

  ttl {
    attribute_name = "ttl"
    enabled        = true
  }

  server_side_encryption {
    enabled     = var.enable_encryption
    kms_key_id  = var.enable_encryption ? aws_kms_key.dynamodb[0].arn : null
  }

  point_in_time_recovery {
    enabled = var.enable_point_in_time_recovery
  }

  tags = {
    Name = "${var.environment}-metrics"
    Purpose = "Store aggregated metrics"
  }
}

# KMS Key for DynamoDB encryption
resource "aws_kms_key" "dynamodb" {
  count = var.enable_encryption ? 1 : 0

  description             = "KMS key for DynamoDB encryption"
  deletion_window_in_days = 7

  tags = {
    Name = "${var.environment}-dynamodb-kms-key"
  }
}

resource "aws_kms_alias" "dynamodb" {
  count = var.enable_encryption ? 1 : 0

  name          = "alias/${var.environment}-dynamodb-key"
  target_key_id = aws_kms_key.dynamodb[0].key_id
}

# Auto-scaling for DynamoDB tables (if using PROVISIONED mode)
resource "aws_appautoscaling_target" "dynamodb_table_read_target" {
  count = var.billing_mode == "PROVISIONED" && var.enable_autoscaling ? length(local.table_names) : 0

  max_capacity       = var.autoscaling_read_max_capacity
  min_capacity       = var.autoscaling_read_min_capacity
  resource_id        = "table/${local.table_names[count.index]}"
  scalable_dimension = "dynamodb:table:ReadCapacityUnits"
  service_namespace  = "dynamodb"

  depends_on = [
    aws_dynamodb_table.streaming_results,
    aws_dynamodb_table.user_sessions,
    aws_dynamodb_table.metrics
  ]
}

resource "aws_appautoscaling_target" "dynamodb_table_write_target" {
  count = var.billing_mode == "PROVISIONED" && var.enable_autoscaling ? length(local.table_names) : 0

  max_capacity       = var.autoscaling_write_max_capacity
  min_capacity       = var.autoscaling_write_min_capacity
  resource_id        = "table/${local.table_names[count.index]}"
  scalable_dimension = "dynamodb:table:WriteCapacityUnits"
  service_namespace  = "dynamodb"

  depends_on = [
    aws_dynamodb_table.streaming_results,
    aws_dynamodb_table.user_sessions,
    aws_dynamodb_table.metrics
  ]
}

# Auto-scaling policies
resource "aws_appautoscaling_policy" "dynamodb_table_read_policy" {
  count = var.billing_mode == "PROVISIONED" && var.enable_autoscaling ? length(local.table_names) : 0

  name               = "${local.table_names[count.index]}-read-scaling-policy"
  policy_type        = "TargetTrackingScaling"
  resource_id        = aws_appautoscaling_target.dynamodb_table_read_target[count.index].resource_id
  scalable_dimension = aws_appautoscaling_target.dynamodb_table_read_target[count.index].scalable_dimension
  service_namespace  = aws_appautoscaling_target.dynamodb_table_read_target[count.index].service_namespace

  target_tracking_scaling_policy_configuration {
    predefined_metric_specification {
      predefined_metric_type = "DynamoDBReadCapacityUtilization"
    }
    target_value = var.autoscaling_target_value
  }
}

resource "aws_appautoscaling_policy" "dynamodb_table_write_policy" {
  count = var.billing_mode == "PROVISIONED" && var.enable_autoscaling ? length(local.table_names) : 0

  name               = "${local.table_names[count.index]}-write-scaling-policy"
  policy_type        = "TargetTrackingScaling"
  resource_id        = aws_appautoscaling_target.dynamodb_table_write_target[count.index].resource_id
  scalable_dimension = aws_appautoscaling_target.dynamodb_table_write_target[count.index].scalable_dimension
  service_namespace  = aws_appautoscaling_target.dynamodb_table_write_target[count.index].service_namespace

  target_tracking_scaling_policy_configuration {
    predefined_metric_specification {
      predefined_metric_type = "DynamoDBWriteCapacityUtilization"
    }
    target_value = var.autoscaling_target_value
  }
}

# Local values
locals {
  table_names = [
    aws_dynamodb_table.streaming_results.name,
    aws_dynamodb_table.user_sessions.name,
    aws_dynamodb_table.metrics.name
  ]

  table_arns = [
    aws_dynamodb_table.streaming_results.arn,
    aws_dynamodb_table.user_sessions.arn,
    aws_dynamodb_table.metrics.arn
  ]
}
