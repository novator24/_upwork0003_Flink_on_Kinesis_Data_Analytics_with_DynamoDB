# Variables for Monitoring Module

variable "environment" {
  description = "Environment name"
  type        = string
}

variable "msk_cluster_arn" {
  description = "ARN of the MSK cluster"
  type        = string
}

variable "emr_cluster_id" {
  description = "ID of the EMR cluster"
  type        = string
}

variable "flink_app_name" {
  description = "Name of the Flink application"
  type        = string
}

variable "alert_email" {
  description = "Email address for alerts"
  type        = string
  default     = ""
}

variable "log_retention_days" {
  description = "CloudWatch log retention in days"
  type        = number
  default     = 7
}

variable "enable_detailed_monitoring" {
  description = "Enable detailed CloudWatch monitoring"
  type        = bool
  default     = true
}
