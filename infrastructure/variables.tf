# Variables for AWS Streaming Data Processing Demo

variable "aws_region" {
  description = "AWS region for resources"
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Environment name"
  type        = string
  default     = "demo"
}

variable "owner" {
  description = "Resource owner"
  type        = string
  default     = "streaming-demo-team"
}

# VPC Configuration
variable "vpc_cidr" {
  description = "CIDR block for VPC"
  type        = string
  default     = "10.0.0.0/16"
}

# MSK Configuration
variable "kafka_version" {
  description = "Kafka version for MSK"
  type        = string
  default     = "2.8.1"
}

variable "msk_instance_type" {
  description = "Instance type for MSK brokers"
  type        = string
  default     = "kafka.m5.large"
}

variable "msk_storage_size" {
  description = "Storage size per broker in GB"
  type        = number
  default     = 100
}

# EMR Configuration
variable "emr_release_label" {
  description = "EMR release label"
  type        = string
  default     = "emr-6.9.0"
}

variable "emr_master_instance_type" {
  description = "Instance type for EMR master node"
  type        = string
  default     = "m5.xlarge"
}

variable "emr_worker_instance_type" {
  description = "Instance type for EMR worker nodes"
  type        = string
  default     = "m5.large"
}

variable "emr_worker_instance_count" {
  description = "Number of EMR worker instances"
  type        = number
  default     = 2
}

# Flink Configuration
variable "flink_runtime_environment" {
  description = "Flink runtime environment"
  type        = string
  default     = "FLINK-1_15"
}

variable "flink_parallelism" {
  description = "Flink application parallelism"
  type        = number
  default     = 2
}

variable "flink_parallelism_per_kpu" {
  description = "Parallelism per KPU for Flink"
  type        = number
  default     = 1
}

# DynamoDB Configuration
variable "dynamodb_billing_mode" {
  description = "DynamoDB billing mode"
  type        = string
  default     = "PAY_PER_REQUEST"
}

variable "dynamodb_read_capacity" {
  description = "DynamoDB read capacity units (for PROVISIONED mode)"
  type        = number
  default     = 20
}

variable "dynamodb_write_capacity" {
  description = "DynamoDB write capacity units (for PROVISIONED mode)"
  type        = number
  default     = 20
}

# Monitoring Configuration
variable "enable_detailed_monitoring" {
  description = "Enable detailed CloudWatch monitoring"
  type        = bool
  default     = true
}

variable "log_retention_days" {
  description = "CloudWatch log retention in days"
  type        = number
  default     = 7
}

# Security Configuration
variable "enable_encryption" {
  description = "Enable encryption for all services"
  type        = bool
  default     = true
}

variable "allowed_cidr_blocks" {
  description = "CIDR blocks allowed to access resources"
  type        = list(string)
  default     = ["10.0.0.0/16"]
}
