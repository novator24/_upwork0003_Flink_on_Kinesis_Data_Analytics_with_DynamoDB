# Outputs for EMR Module

output "cluster_id" {
  description = "ID of the EMR cluster"
  value       = aws_emr_cluster.main.id
}

output "cluster_arn" {
  description = "ARN of the EMR cluster"
  value       = aws_emr_cluster.main.arn
}

output "cluster_name" {
  description = "Name of the EMR cluster"
  value       = aws_emr_cluster.main.name
}

output "master_public_dns" {
  description = "Public DNS name of the EMR master node"
  value       = aws_emr_cluster.main.master_public_dns
}

output "log_uri" {
  description = "S3 log URI for the EMR cluster"
  value       = aws_emr_cluster.main.log_uri
}

output "s3_bucket_name" {
  description = "Name of the S3 bucket for EMR logs"
  value       = aws_s3_bucket.emr_logs.bucket
}
