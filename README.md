# AWS Streaming Data Processing Demo

A comprehensive demonstration of AWS streaming data processing capabilities using Amazon MSK (Kafka), Apache Spark on EMR, Apache Flink on Kinesis Data Analytics, and DynamoDB.

## Architecture Overview

This project demonstrates a complete streaming data pipeline with the following components:

- **Amazon MSK (Kafka)** - Streaming data ingestion and message queuing
- **Apache Spark on EMR** - Batch and micro-batch processing of Kafka streams
- **Apache Flink on Kinesis Data Analytics** - Low-latency stream processing
- **Amazon DynamoDB** - NoSQL database for storing processed results
- **Infrastructure as Code** - Terraform for provisioning AWS resources
- **CI/CD Pipeline** - Automated deployment and testing
- **Monitoring & Alerting** - CloudWatch integration for operational insights

## Project Structure

```
├── infrastructure/          # Terraform IaC
├── kafka-producer/         # Data generator for Kafka
├── spark-jobs/            # EMR Spark applications
├── flink-applications/    # Kinesis Data Analytics Flink apps
├── dynamodb-schemas/      # DynamoDB table definitions
├── cicd/                 # CI/CD pipeline configurations
├── monitoring/           # CloudWatch dashboards and alarms
├── scripts/             # Utility scripts for deployment
└── docs/               # Documentation
```

## Prerequisites

- AWS CLI configured with appropriate permissions
- Terraform >= 1.0
- Docker
- Java 11+
- Maven 3.6+
- AWS Certification (Associate/Professional in Data Analytics, DevOps, or Solutions Architect)

## Quick Start

1. **Deploy Infrastructure**
   ```bash
   cd infrastructure
   terraform init
   terraform plan
   terraform apply
   ```

2. **Build and Deploy Applications**
   ```bash
   ./scripts/build-all.sh
   ./scripts/deploy-all.sh
   ```

3. **Start Data Generation**
   ```bash
   cd kafka-producer
   ./run-producer.sh
   ```

## Security Features

- VPC with private subnets
- IAM roles with least privilege access
- VPC endpoints for private connectivity
- Encryption in transit and at rest
- Security groups with minimal required access

## Monitoring

- Real-time CloudWatch dashboards
- Custom metrics and alarms
- Log aggregation and analysis
- Performance optimization recommendations

## Cost Optimization

- Auto-scaling configurations
- Spot instances for EMR clusters
- DynamoDB on-demand pricing
- Resource tagging for cost allocation

---

*This project serves as a comprehensive reference for building production-ready streaming data pipelines on AWS.*