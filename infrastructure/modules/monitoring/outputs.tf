# Outputs for Monitoring Module

output "dashboard_url" {
  description = "URL of the CloudWatch dashboard"
  value       = "https://${data.aws_region.current.name}.console.aws.amazon.com/cloudwatch/home?region=${data.aws_region.current.name}#dashboards:name=${aws_cloudwatch_dashboard.streaming_dashboard.dashboard_name}"
}

output "dashboard_name" {
  description = "Name of the CloudWatch dashboard"
  value       = aws_cloudwatch_dashboard.streaming_dashboard.dashboard_name
}

output "sns_topic_arn" {
  description = "ARN of the SNS topic for alerts"
  value       = aws_sns_topic.alerts.arn
}

output "log_group_names" {
  description = "Names of the CloudWatch log groups"
  value = [
    aws_cloudwatch_log_group.emr_logs.name,
    aws_cloudwatch_log_group.application_logs.name
  ]
}

output "alarm_names" {
  description = "Names of the CloudWatch alarms"
  value = [
    aws_cloudwatch_metric_alarm.msk_high_cpu.alarm_name,
    aws_cloudwatch_metric_alarm.msk_disk_usage.alarm_name,
    aws_cloudwatch_metric_alarm.emr_cluster_unhealthy.alarm_name,
    aws_cloudwatch_metric_alarm.flink_high_errors.alarm_name,
    aws_cloudwatch_metric_alarm.dynamodb_throttles.alarm_name,
    aws_cloudwatch_metric_alarm.application_errors.alarm_name
  ]
}
