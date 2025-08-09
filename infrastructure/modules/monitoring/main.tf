# Monitoring Module for AWS Streaming Data Processing Demo

# CloudWatch Dashboard
resource "aws_cloudwatch_dashboard" "streaming_dashboard" {
  dashboard_name = "${var.environment}-streaming-dashboard"

  dashboard_body = jsonencode({
    widgets = [
      {
        type   = "metric"
        x      = 0
        y      = 0
        width  = 12
        height = 6

        properties = {
          metrics = [
            ["AWS/Kafka", "MessagesInPerSec", "Cluster Name", local.msk_cluster_name],
            [".", "BytesInPerSec", ".", "."],
            [".", "BytesOutPerSec", ".", "."]
          ]
          view    = "timeSeries"
          stacked = false
          region  = data.aws_region.current.name
          title   = "MSK Kafka Metrics"
          period  = 300
        }
      },
      {
        type   = "metric"
        x      = 12
        y      = 0
        width  = 12
        height = 6

        properties = {
          metrics = [
            ["AWS/ElasticMapReduce", "AppsRunning", "JobFlowId", var.emr_cluster_id],
            [".", "AppsPending", ".", "."],
            [".", "AppsCompleted", ".", "."]
          ]
          view    = "timeSeries"
          stacked = false
          region  = data.aws_region.current.name
          title   = "EMR Application Metrics"
          period  = 300
        }
      },
      {
        type   = "metric"
        x      = 0
        y      = 6
        width  = 12
        height = 6

        properties = {
          metrics = [
            ["AWS/KinesisAnalytics", "Records.Out.Per.Sec", "Application", var.flink_app_name],
            [".", "Records.In.Per.Sec", ".", "."],
            [".", "Bytes.Out.Per.Sec", ".", "."],
            [".", "Bytes.In.Per.Sec", ".", "."]
          ]
          view    = "timeSeries"
          stacked = false
          region  = data.aws_region.current.name
          title   = "Flink Application Metrics"
          period  = 300
        }
      },
      {
        type   = "metric"
        x      = 12
        y      = 6
        width  = 12
        height = 6

        properties = {
          metrics = [
            ["AWS/DynamoDB", "ConsumedReadCapacityUnits", "TableName", "${var.environment}-streaming-results"],
            [".", "ConsumedWriteCapacityUnits", ".", "."],
            [".", "ThrottledRequests", ".", "."]
          ]
          view    = "timeSeries"
          stacked = false
          region  = data.aws_region.current.name
          title   = "DynamoDB Metrics"
          period  = 300
        }
      },
      {
        type   = "log"
        x      = 0
        y      = 12
        width  = 24
        height = 6

        properties = {
          query   = "SOURCE '/aws/msk/${var.environment}-cluster' | fields @timestamp, @message | sort @timestamp desc | limit 100"
          region  = data.aws_region.current.name
          title   = "MSK Cluster Logs"
          view    = "table"
        }
      }
    ]
  })
}

# CloudWatch Alarms for MSK
resource "aws_cloudwatch_metric_alarm" "msk_high_cpu" {
  alarm_name          = "${var.environment}-msk-high-cpu"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = "2"
  metric_name         = "CpuUser"
  namespace           = "AWS/Kafka"
  period              = "300"
  statistic           = "Average"
  threshold           = "80"
  alarm_description   = "This metric monitors MSK CPU utilization"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    "Cluster Name" = local.msk_cluster_name
  }

  tags = {
    Name = "${var.environment}-msk-high-cpu-alarm"
  }
}

resource "aws_cloudwatch_metric_alarm" "msk_disk_usage" {
  alarm_name          = "${var.environment}-msk-disk-usage"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = "2"
  metric_name         = "KafkaDataLogsDiskUsed"
  namespace           = "AWS/Kafka"
  period              = "300"
  statistic           = "Average"
  threshold           = "80"
  alarm_description   = "This metric monitors MSK disk usage"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    "Cluster Name" = local.msk_cluster_name
  }

  tags = {
    Name = "${var.environment}-msk-disk-usage-alarm"
  }
}

# CloudWatch Alarms for EMR
resource "aws_cloudwatch_metric_alarm" "emr_cluster_unhealthy" {
  alarm_name          = "${var.environment}-emr-cluster-unhealthy"
  comparison_operator = "LessThanThreshold"
  evaluation_periods  = "1"
  metric_name         = "IsIdle"
  namespace           = "AWS/ElasticMapReduce"
  period              = "300"
  statistic           = "Average"
  threshold           = "1"
  alarm_description   = "This metric monitors EMR cluster health"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    JobFlowId = var.emr_cluster_id
  }

  tags = {
    Name = "${var.environment}-emr-unhealthy-alarm"
  }
}

# CloudWatch Alarms for Flink
resource "aws_cloudwatch_metric_alarm" "flink_high_errors" {
  alarm_name          = "${var.environment}-flink-high-errors"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = "2"
  metric_name         = "numRecordsOutPerSecond"
  namespace           = "AWS/KinesisAnalytics"
  period              = "300"
  statistic           = "Sum"
  threshold           = "0"
  alarm_description   = "This metric monitors Flink application errors"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  treat_missing_data  = "breaching"

  dimensions = {
    Application = var.flink_app_name
  }

  tags = {
    Name = "${var.environment}-flink-errors-alarm"
  }
}

# CloudWatch Alarms for DynamoDB
resource "aws_cloudwatch_metric_alarm" "dynamodb_throttles" {
  alarm_name          = "${var.environment}-dynamodb-throttles"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = "2"
  metric_name         = "ThrottledRequests"
  namespace           = "AWS/DynamoDB"
  period              = "300"
  statistic           = "Sum"
  threshold           = "0"
  alarm_description   = "This metric monitors DynamoDB throttling"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    TableName = "${var.environment}-streaming-results"
  }

  tags = {
    Name = "${var.environment}-dynamodb-throttles-alarm"
  }
}

# SNS Topic for Alerts
resource "aws_sns_topic" "alerts" {
  name = "${var.environment}-streaming-alerts"

  tags = {
    Name = "${var.environment}-streaming-alerts"
  }
}

resource "aws_sns_topic_subscription" "email_alerts" {
  count = var.alert_email != "" ? 1 : 0

  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# CloudWatch Log Groups
resource "aws_cloudwatch_log_group" "emr_logs" {
  name              = "/aws/emr/${var.environment}/logs"
  retention_in_days = var.log_retention_days

  tags = {
    Name = "${var.environment}-emr-logs"
  }
}

resource "aws_cloudwatch_log_group" "application_logs" {
  name              = "/aws/streaming/${var.environment}/application"
  retention_in_days = var.log_retention_days

  tags = {
    Name = "${var.environment}-application-logs"
  }
}

# Custom CloudWatch Metrics
resource "aws_cloudwatch_log_metric_filter" "error_count" {
  name           = "${var.environment}-error-count"
  log_group_name = aws_cloudwatch_log_group.application_logs.name
  pattern        = "ERROR"

  metric_transformation {
    name      = "ErrorCount"
    namespace = "StreamingDemo/Application"
    value     = "1"
  }
}

resource "aws_cloudwatch_metric_alarm" "application_errors" {
  alarm_name          = "${var.environment}-application-errors"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = "2"
  metric_name         = "ErrorCount"
  namespace           = "StreamingDemo/Application"
  period              = "300"
  statistic           = "Sum"
  threshold           = "10"
  alarm_description   = "This metric monitors application errors"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  treat_missing_data  = "notBreaching"

  tags = {
    Name = "${var.environment}-application-errors-alarm"
  }
}

# CloudWatch Insights Queries
resource "aws_cloudwatch_query_definition" "msk_performance" {
  name = "${var.environment}-msk-performance-analysis"

  log_group_names = [
    "/aws/msk/${var.environment}-cluster"
  ]

  query_string = <<EOF
fields @timestamp, @message
| filter @message like /performance|latency|throughput/
| sort @timestamp desc
| limit 100
EOF
}

resource "aws_cloudwatch_query_definition" "error_analysis" {
  name = "${var.environment}-error-analysis"

  log_group_names = [
    aws_cloudwatch_log_group.application_logs.name,
    aws_cloudwatch_log_group.emr_logs.name
  ]

  query_string = <<EOF
fields @timestamp, @message
| filter @message like /ERROR|WARN|Exception/
| sort @timestamp desc
| limit 50
EOF
}

# Data sources and locals
data "aws_region" "current" {}

locals {
  msk_cluster_name = split("/", var.msk_cluster_arn)[1]
}
