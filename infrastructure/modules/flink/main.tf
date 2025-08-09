# Flink Module for AWS Streaming Data Processing Demo

# Security Group for Flink Application
resource "aws_security_group" "flink" {
  name_prefix = "${var.environment}-flink-"
  vpc_id      = var.vpc_id

  ingress {
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = [data.aws_vpc.main.cidr_block]
    description = "HTTPS"
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "${var.environment}-flink-security-group"
  }

  lifecycle {
    create_before_destroy = true
  }
}

# S3 Bucket for Flink application code
resource "aws_s3_bucket" "flink_apps" {
  bucket        = "${var.environment}-flink-apps-${random_string.bucket_suffix.result}"
  force_destroy = true

  tags = {
    Name = "${var.environment}-flink-apps"
  }
}

resource "aws_s3_bucket_versioning" "flink_apps" {
  bucket = aws_s3_bucket.flink_apps.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "flink_apps" {
  bucket = aws_s3_bucket.flink_apps.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "flink_apps" {
  bucket = aws_s3_bucket.flink_apps.id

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

# CloudWatch Log Group for Flink
resource "aws_cloudwatch_log_group" "flink" {
  name              = "/aws/kinesis-analytics/${var.environment}-flink-app"
  retention_in_days = 7

  tags = {
    Name = "${var.environment}-flink-log-group"
  }
}

# CloudWatch Log Stream for Flink
resource "aws_cloudwatch_log_stream" "flink" {
  name           = "${var.environment}-flink-log-stream"
  log_group_name = aws_cloudwatch_log_group.flink.name
}

# VPC Configuration for Flink
resource "aws_kinesisanalyticsv2_application" "flink_app" {
  name                   = "${var.environment}-flink-streaming-app"
  runtime_environment   = var.runtime_environment
  service_execution_role = var.flink_role_arn

  application_configuration {
    application_code_configuration {
      code_content {
        s3_content_location {
          bucket_arn = aws_s3_bucket.flink_apps.arn
          file_key   = "flink-streaming-app.jar"
        }
      }
      code_content_type = "ZIPFILE"
    }

    environment_properties {
      property_group {
        property_group_id = "kinesis.analytics.flink.run.options"
        property_map = {
          "python"    = "streaming_app.py"
          "jarfile"   = "flink-streaming-app.jar"
        }
      }
      property_group {
        property_group_id = "kafka.config"
        property_map = {
          "bootstrap.servers" = var.kafka_bootstrap_servers
          "group.id"         = "${var.environment}-flink-consumer-group"
          "topic"            = "streaming-events"
        }
      }
      property_group {
        property_group_id = "dynamodb.config"
        property_map = {
          "table.name" = var.dynamodb_table_name
          "region"     = data.aws_region.current.name
        }
      }
    }

    flink_application_configuration {
      checkpoint_configuration {
        configuration_type = "DEFAULT"
      }
      monitoring_configuration {
        configuration_type = "DEFAULT"
        log_level         = "INFO"
        metrics_level     = "APPLICATION"
      }
      parallelism_configuration {
        configuration_type   = "CUSTOM"
        parallelism         = var.parallelism
        parallelism_per_kpu = var.parallelism_per_kpu
        auto_scaling_enabled = true
      }
    }

    vpc_configuration {
      security_group_ids = [aws_security_group.flink.id]
      subnet_ids         = var.subnet_ids
    }
  }

  tags = {
    Name = "${var.environment}-flink-streaming-app"
  }

  depends_on = [
    aws_cloudwatch_log_group.flink,
    aws_s3_object.sample_flink_jar
  ]
}

# Sample Flink JAR file placeholder
resource "aws_s3_object" "sample_flink_jar" {
  bucket = aws_s3_bucket.flink_apps.bucket
  key    = "flink-streaming-app.jar"
  source = "${path.module}/sample-flink-app.jar"
  etag   = filemd5("${path.module}/sample-flink-app.jar")

  depends_on = [local_file.sample_jar]
}

# Create a placeholder JAR file for demo purposes
resource "local_file" "sample_jar" {
  content = base64encode("PK\x03\x04") # Minimal ZIP/JAR file header
  filename = "${path.module}/sample-flink-app.jar"
}

# Flink Application Log Configuration
resource "aws_kinesisanalyticsv2_application" "flink_app_logs" {
  count = var.enable_application_logs ? 1 : 0
  
  name                   = "${var.environment}-flink-logs-app"
  runtime_environment   = var.runtime_environment
  service_execution_role = var.flink_role_arn

  application_configuration {
    application_code_configuration {
      code_content {
        text_content = <<EOF
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;

public class FlinkStreamingApp {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(60000);
        
        // Kafka consumer configuration would go here
        // DynamoDB sink configuration would go here
        
        env.execute("Flink Streaming Application");
    }
}
EOF
      }
      code_content_type = "PLAINTEXT"
    }

    application_snapshot_configuration {
      snapshots_enabled = true
    }
  }

  cloudwatch_logging_options {
    log_stream_arn = aws_cloudwatch_log_stream.flink.arn
  }

  tags = {
    Name = "${var.environment}-flink-logs-app"
  }
}

# Data sources
data "aws_vpc" "main" {
  id = var.vpc_id
}

data "aws_region" "current" {}
