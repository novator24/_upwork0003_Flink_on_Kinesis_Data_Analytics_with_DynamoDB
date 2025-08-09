# Outputs for Flink Module

output "application_name" {
  description = "Name of the Flink application"
  value       = aws_kinesisanalyticsv2_application.flink_app.name
}

output "application_arn" {
  description = "ARN of the Flink application"
  value       = aws_kinesisanalyticsv2_application.flink_app.arn
}

output "application_id" {
  description = "ID of the Flink application"
  value       = aws_kinesisanalyticsv2_application.flink_app.id
}

output "s3_bucket_name" {
  description = "Name of the S3 bucket for Flink applications"
  value       = aws_s3_bucket.flink_apps.bucket
}

output "log_group_name" {
  description = "Name of the CloudWatch log group for Flink"
  value       = aws_cloudwatch_log_group.flink.name
}

output "security_group_id" {
  description = "Security group ID for the Flink application"
  value       = aws_security_group.flink.id
}
