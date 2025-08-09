# Outputs for IAM Module

output "emr_service_role_arn" {
  description = "ARN of the EMR service role"
  value       = aws_iam_role.emr_service_role.arn
}

output "emr_instance_profile_arn" {
  description = "ARN of the EMR instance profile"
  value       = aws_iam_instance_profile.emr_instance_profile.arn
}

output "emr_instance_role_arn" {
  description = "ARN of the EMR instance role"
  value       = aws_iam_role.emr_instance_role.arn
}

output "flink_service_role_arn" {
  description = "ARN of the Flink service role"
  value       = aws_iam_role.flink_service_role.arn
}

output "lambda_producer_role_arn" {
  description = "ARN of the Lambda producer role"
  value       = aws_iam_role.lambda_producer_role.arn
}
