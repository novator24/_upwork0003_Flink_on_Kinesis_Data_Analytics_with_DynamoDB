# Variables for MSK Module

variable "environment" {
  description = "Environment name"
  type        = string
}

variable "vpc_id" {
  description = "VPC ID where MSK cluster will be created"
  type        = string
}

variable "private_subnet_ids" {
  description = "List of private subnet IDs for MSK cluster"
  type        = list(string)
}

variable "kafka_version" {
  description = "Kafka version for MSK cluster"
  type        = string
  default     = "2.8.1"
}

variable "instance_type" {
  description = "Instance type for MSK brokers"
  type        = string
  default     = "kafka.m5.large"
}

variable "storage_size" {
  description = "Storage size per broker in GB"
  type        = number
  default     = 100
}
