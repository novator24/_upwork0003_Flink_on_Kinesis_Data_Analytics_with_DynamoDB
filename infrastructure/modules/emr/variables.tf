# Variables for EMR Module

variable "environment" {
  description = "Environment name"
  type        = string
}

variable "vpc_id" {
  description = "VPC ID where EMR cluster will be created"
  type        = string
}

variable "private_subnet_id" {
  description = "Private subnet ID for EMR cluster"
  type        = string
}

variable "emr_service_role" {
  description = "ARN of the EMR service role"
  type        = string
}

variable "emr_instance_profile" {
  description = "ARN of the EMR instance profile"
  type        = string
}

variable "release_label" {
  description = "EMR release label"
  type        = string
  default     = "emr-6.9.0"
}

variable "master_instance_type" {
  description = "Instance type for EMR master node"
  type        = string
  default     = "m5.xlarge"
}

variable "worker_instance_type" {
  description = "Instance type for EMR worker nodes"
  type        = string
  default     = "m5.large"
}

variable "worker_instance_count" {
  description = "Number of EMR worker instances"
  type        = number
  default     = 2
}

variable "key_name" {
  description = "EC2 Key Pair name for EMR instances"
  type        = string
  default     = null
}
