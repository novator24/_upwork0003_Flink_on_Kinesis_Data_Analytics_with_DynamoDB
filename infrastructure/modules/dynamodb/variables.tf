# Variables for DynamoDB Module

variable "environment" {
  description = "Environment name"
  type        = string
}

variable "billing_mode" {
  description = "DynamoDB billing mode"
  type        = string
  default     = "PAY_PER_REQUEST"
  validation {
    condition     = contains(["PROVISIONED", "PAY_PER_REQUEST"], var.billing_mode)
    error_message = "Billing mode must be either PROVISIONED or PAY_PER_REQUEST."
  }
}

variable "read_capacity" {
  description = "DynamoDB read capacity units (for PROVISIONED mode)"
  type        = number
  default     = 20
}

variable "write_capacity" {
  description = "DynamoDB write capacity units (for PROVISIONED mode)"
  type        = number
  default     = 20
}

variable "gsi_read_capacity" {
  description = "DynamoDB GSI read capacity units (for PROVISIONED mode)"
  type        = number
  default     = 10
}

variable "gsi_write_capacity" {
  description = "DynamoDB GSI write capacity units (for PROVISIONED mode)"
  type        = number
  default     = 10
}

variable "enable_encryption" {
  description = "Enable encryption for DynamoDB tables"
  type        = bool
  default     = true
}

variable "enable_point_in_time_recovery" {
  description = "Enable point-in-time recovery for DynamoDB tables"
  type        = bool
  default     = true
}

variable "enable_streams" {
  description = "Enable DynamoDB streams"
  type        = bool
  default     = true
}

variable "enable_autoscaling" {
  description = "Enable auto-scaling for DynamoDB tables (PROVISIONED mode only)"
  type        = bool
  default     = true
}

variable "autoscaling_read_min_capacity" {
  description = "Minimum read capacity for auto-scaling"
  type        = number
  default     = 5
}

variable "autoscaling_read_max_capacity" {
  description = "Maximum read capacity for auto-scaling"
  type        = number
  default     = 100
}

variable "autoscaling_write_min_capacity" {
  description = "Minimum write capacity for auto-scaling"
  type        = number
  default     = 5
}

variable "autoscaling_write_max_capacity" {
  description = "Maximum write capacity for auto-scaling"
  type        = number
  default     = 100
}

variable "autoscaling_target_value" {
  description = "Target value for auto-scaling (percentage)"
  type        = number
  default     = 70
}
