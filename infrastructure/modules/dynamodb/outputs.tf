# Outputs for DynamoDB Module

output "table_names" {
  description = "Names of the DynamoDB tables"
  value       = local.table_names
}

output "table_arns" {
  description = "ARNs of the DynamoDB tables"
  value       = local.table_arns
}

output "streaming_results_table_name" {
  description = "Name of the streaming results table"
  value       = aws_dynamodb_table.streaming_results.name
}

output "streaming_results_table_arn" {
  description = "ARN of the streaming results table"
  value       = aws_dynamodb_table.streaming_results.arn
}

output "user_sessions_table_name" {
  description = "Name of the user sessions table"
  value       = aws_dynamodb_table.user_sessions.name
}

output "user_sessions_table_arn" {
  description = "ARN of the user sessions table"
  value       = aws_dynamodb_table.user_sessions.arn
}

output "metrics_table_name" {
  description = "Name of the metrics table"
  value       = aws_dynamodb_table.metrics.name
}

output "metrics_table_arn" {
  description = "ARN of the metrics table"
  value       = aws_dynamodb_table.metrics.arn
}

output "streaming_results_stream_arn" {
  description = "ARN of the streaming results table stream"
  value       = var.enable_streams ? aws_dynamodb_table.streaming_results.stream_arn : null
}

output "user_sessions_stream_arn" {
  description = "ARN of the user sessions table stream"
  value       = var.enable_streams ? aws_dynamodb_table.user_sessions.stream_arn : null
}

output "kms_key_id" {
  description = "KMS key ID for DynamoDB encryption"
  value       = var.enable_encryption ? aws_kms_key.dynamodb[0].key_id : null
}

output "kms_key_arn" {
  description = "KMS key ARN for DynamoDB encryption"
  value       = var.enable_encryption ? aws_kms_key.dynamodb[0].arn : null
}
