# EMR Module for AWS Streaming Data Processing Demo

# Security Group for EMR Master
resource "aws_security_group" "emr_master" {
  name_prefix = "${var.environment}-emr-master-"
  vpc_id      = var.vpc_id

  ingress {
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = [data.aws_vpc.main.cidr_block]
    description = "SSH"
  }

  ingress {
    from_port   = 8088
    to_port     = 8088
    protocol    = "tcp"
    cidr_blocks = [data.aws_vpc.main.cidr_block]
    description = "YARN ResourceManager"
  }

  ingress {
    from_port   = 18080
    to_port     = 18080
    protocol    = "tcp"
    cidr_blocks = [data.aws_vpc.main.cidr_block]
    description = "Spark History Server"
  }

  ingress {
    from_port   = 4040
    to_port     = 4044
    protocol    = "tcp"
    cidr_blocks = [data.aws_vpc.main.cidr_block]
    description = "Spark UI"
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "${var.environment}-emr-master-sg"
  }

  lifecycle {
    create_before_destroy = true
  }
}

# Security Group for EMR Workers
resource "aws_security_group" "emr_worker" {
  name_prefix = "${var.environment}-emr-worker-"
  vpc_id      = var.vpc_id

  ingress {
    from_port       = 0
    to_port         = 65535
    protocol        = "tcp"
    security_groups = [aws_security_group.emr_master.id]
    description     = "All traffic from master"
  }

  ingress {
    from_port = 0
    to_port   = 65535
    protocol  = "tcp"
    self      = true
    description = "All traffic within workers"
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "${var.environment}-emr-worker-sg"
  }

  lifecycle {
    create_before_destroy = true
  }
}

# S3 Bucket for EMR logs and artifacts
resource "aws_s3_bucket" "emr_logs" {
  bucket        = "${var.environment}-emr-logs-${random_string.bucket_suffix.result}"
  force_destroy = true

  tags = {
    Name = "${var.environment}-emr-logs"
  }
}

resource "aws_s3_bucket_versioning" "emr_logs" {
  bucket = aws_s3_bucket.emr_logs.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "emr_logs" {
  bucket = aws_s3_bucket.emr_logs.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "emr_logs" {
  bucket = aws_s3_bucket.emr_logs.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "random_string" "bucket_suffix" {
  length  = 8
  special = false
  upper   = false
}

# EMR Cluster
resource "aws_emr_cluster" "main" {
  name          = "${var.environment}-spark-cluster"
  release_label = var.release_label
  applications  = ["Spark", "Hadoop", "Hive", "Livy", "JupyterEnterpriseGateway"]

  termination_protection            = false
  keep_job_flow_alive_when_no_steps = true
  log_uri                          = "s3://${aws_s3_bucket.emr_logs.bucket}/logs/"

  ec2_attributes {
    key_name                          = var.key_name
    subnet_id                         = var.private_subnet_id
    emr_managed_master_security_group = aws_security_group.emr_master.id
    emr_managed_slave_security_group  = aws_security_group.emr_worker.id
    instance_profile                  = var.emr_instance_profile
  }

  master_instance_group {
    instance_type = var.master_instance_type
  }

  core_instance_group {
    instance_type  = var.worker_instance_type
    instance_count = var.worker_instance_count

    ebs_config {
      size                 = 100
      type                 = "gp3"
      volumes_per_instance = 1
    }
  }

  service_role = var.emr_service_role

  configurations_json = jsonencode([
    {
      "Classification" : "spark-defaults",
      "Properties" : {
        "spark.serializer" : "org.apache.spark.serializer.KryoSerializer",
        "spark.sql.adaptive.enabled" : "true",
        "spark.sql.adaptive.coalescePartitions.enabled" : "true",
        "spark.dynamicAllocation.enabled" : "true",
        "spark.dynamicAllocation.minExecutors" : "1",
        "spark.dynamicAllocation.maxExecutors" : "20",
        "spark.sql.streaming.metricsEnabled" : "true",
        "spark.sql.streaming.ui.enabled" : "true"
      }
    },
    {
      "Classification" : "spark-hive-site",
      "Properties" : {
        "hive.metastore.client.factory.class" : "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory"
      }
    }
  ])

  bootstrap_action {
    path = "s3://${aws_s3_bucket.emr_logs.bucket}/bootstrap/kafka-dependencies.sh"
    name = "Install Kafka Dependencies"
  }

  tags = {
    Name = "${var.environment}-spark-cluster"
  }

  depends_on = [aws_s3_object.bootstrap_script]
}

# Bootstrap script for Kafka dependencies
resource "aws_s3_object" "bootstrap_script" {
  bucket = aws_s3_bucket.emr_logs.bucket
  key    = "bootstrap/kafka-dependencies.sh"
  content = <<EOF
#!/bin/bash
# Install Kafka dependencies for Spark
sudo yum update -y

# Download Kafka connector JARs for Spark
cd /usr/lib/spark/jars
sudo wget https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.3.0/spark-sql-kafka-0-10_2.12-3.3.0.jar
sudo wget https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.2.0/kafka-clients-3.2.0.jar
sudo wget https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.3.0/spark-token-provider-kafka-0-10_2.12-3.3.0.jar

# Download DynamoDB connector for Spark
sudo wget https://repo1.maven.org/maven2/com/audienceproject/spark-dynamodb_2.12/1.1.2/spark-dynamodb_2.12-1.1.2.jar

# Set permissions
sudo chmod 644 *.jar
sudo chown root:root *.jar

echo "Bootstrap completed successfully"
EOF
}

# Data source for VPC
data "aws_vpc" "main" {
  id = var.vpc_id
}
