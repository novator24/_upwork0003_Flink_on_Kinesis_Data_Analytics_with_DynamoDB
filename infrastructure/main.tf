# AWS Streaming Data Processing Demo - Main Terraform Configuration
terraform {
  required_version = ">= 1.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
  
  default_tags {
    tags = {
      Project     = "aws-streaming-demo"
      Environment = var.environment
      Owner       = var.owner
      ManagedBy   = "terraform"
    }
  }
}

# Data sources
data "aws_caller_identity" "current" {}
data "aws_region" "current" {}
data "aws_availability_zones" "available" {
  state = "available"
}

# VPC and Networking
module "vpc" {
  source = "./modules/vpc"
  
  environment         = var.environment
  vpc_cidr           = var.vpc_cidr
  availability_zones = slice(data.aws_availability_zones.available.names, 0, 3)
}

# IAM Roles and Policies
module "iam" {
  source = "./modules/iam"
  
  environment = var.environment
}

# Amazon MSK (Kafka)
module "msk" {
  source = "./modules/msk"
  
  environment         = var.environment
  vpc_id             = module.vpc.vpc_id
  private_subnet_ids = module.vpc.private_subnet_ids
  kafka_version      = var.kafka_version
  instance_type      = var.msk_instance_type
  
  depends_on = [module.vpc]
}

# EMR Cluster
module "emr" {
  source = "./modules/emr"
  
  environment        = var.environment
  vpc_id            = module.vpc.vpc_id
  private_subnet_id = module.vpc.private_subnet_ids[0]
  emr_service_role  = module.iam.emr_service_role_arn
  emr_instance_profile = module.iam.emr_instance_profile_arn
  master_instance_type = var.emr_master_instance_type
  worker_instance_type = var.emr_worker_instance_type
  worker_instance_count = var.emr_worker_instance_count
  
  depends_on = [module.vpc, module.iam]
}

# Kinesis Data Analytics (Flink)
module "flink" {
  source = "./modules/flink"
  
  environment    = var.environment
  vpc_id        = module.vpc.vpc_id
  subnet_ids    = module.vpc.private_subnet_ids
  flink_role_arn = module.iam.flink_service_role_arn
  
  depends_on = [module.vpc, module.iam]
}

# DynamoDB Tables
module "dynamodb" {
  source = "./modules/dynamodb"
  
  environment = var.environment
}

# CloudWatch and Monitoring
module "monitoring" {
  source = "./modules/monitoring"
  
  environment     = var.environment
  msk_cluster_arn = module.msk.cluster_arn
  emr_cluster_id  = module.emr.cluster_id
  flink_app_name  = module.flink.application_name
  
  depends_on = [module.msk, module.emr, module.flink]
}
