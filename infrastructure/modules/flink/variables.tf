# Variables for Flink Module

variable "environment" {
  description = "Environment name"
  type        = string
}

variable "vpc_id" {
  description = "VPC ID where Flink application will be deployed"
  type        = string
}

variable "subnet_ids" {
  description = "List of subnet IDs for Flink application"
  type        = list(string)
}

variable "flink_role_arn" {
  description = "ARN of the Flink service role"
  type        = string
}

variable "runtime_environment" {
  description = "Flink runtime environment"
  type        = string
  default     = "FLINK-1_15"
}

variable "parallelism" {
  description = "Flink application parallelism"
  type        = number
  default     = 2
}

variable "parallelism_per_kpu" {
  description = "Parallelism per KPU for Flink"
  type        = number
  default     = 1
}

variable "kafka_bootstrap_servers" {
  description = "Kafka bootstrap servers"
  type        = string
  default     = "localhost:9092"
}

variable "dynamodb_table_name" {
  description = "DynamoDB table name for Flink sink"
  type        = string
  default     = "streaming-results"
}

variable "enable_application_logs" {
  description = "Enable detailed application logs"
  type        = bool
  default     = true
}
