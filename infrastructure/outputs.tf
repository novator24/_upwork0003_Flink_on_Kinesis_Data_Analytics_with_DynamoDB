# Outputs for AWS Streaming Data Processing Demo

# VPC Outputs
output "vpc_id" {
  description = "ID of the VPC"
  value       = module.vpc.vpc_id
}

output "private_subnet_ids" {
  description = "IDs of the private subnets"
  value       = module.vpc.private_subnet_ids
}

output "public_subnet_ids" {
  description = "IDs of the public subnets"
  value       = module.vpc.public_subnet_ids
}

# MSK Outputs
output "msk_cluster_arn" {
  description = "ARN of the MSK cluster"
  value       = module.msk.cluster_arn
}

output "msk_bootstrap_brokers" {
  description = "Bootstrap brokers for the MSK cluster"
  value       = module.msk.bootstrap_brokers
  sensitive   = true
}

output "msk_bootstrap_brokers_tls" {
  description = "TLS bootstrap brokers for the MSK cluster"
  value       = module.msk.bootstrap_brokers_tls
  sensitive   = true
}

output "msk_zookeeper_connect_string" {
  description = "Zookeeper connection string for the MSK cluster"
  value       = module.msk.zookeeper_connect_string
  sensitive   = true
}

# EMR Outputs
output "emr_cluster_id" {
  description = "ID of the EMR cluster"
  value       = module.emr.cluster_id
}

output "emr_cluster_arn" {
  description = "ARN of the EMR cluster"
  value       = module.emr.cluster_arn
}

output "emr_master_public_dns" {
  description = "Public DNS name of the EMR master node"
  value       = module.emr.master_public_dns
}

# Flink Outputs
output "flink_application_name" {
  description = "Name of the Flink application"
  value       = module.flink.application_name
}

output "flink_application_arn" {
  description = "ARN of the Flink application"
  value       = module.flink.application_arn
}

# DynamoDB Outputs
output "dynamodb_table_names" {
  description = "Names of the DynamoDB tables"
  value       = module.dynamodb.table_names
}

output "dynamodb_table_arns" {
  description = "ARNs of the DynamoDB tables"
  value       = module.dynamodb.table_arns
}

# IAM Outputs
output "emr_service_role_arn" {
  description = "ARN of the EMR service role"
  value       = module.iam.emr_service_role_arn
}

output "emr_instance_profile_arn" {
  description = "ARN of the EMR instance profile"
  value       = module.iam.emr_instance_profile_arn
}

output "flink_service_role_arn" {
  description = "ARN of the Flink service role"
  value       = module.iam.flink_service_role_arn
}

# Monitoring Outputs
output "cloudwatch_dashboard_url" {
  description = "URL of the CloudWatch dashboard"
  value       = module.monitoring.dashboard_url
}

output "log_group_names" {
  description = "Names of the CloudWatch log groups"
  value       = module.monitoring.log_group_names
}
