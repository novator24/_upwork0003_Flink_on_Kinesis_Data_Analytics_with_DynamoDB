# AWS Streaming Data Processing Demo - Deployment Guide

This guide provides step-by-step instructions for deploying the complete AWS streaming data processing solution.

## Architecture Overview

The solution includes:
- **Amazon MSK (Kafka)** - Message streaming and event ingestion
- **Apache Spark on EMR** - Large-scale data processing
- **Apache Flink on Kinesis Data Analytics** - Low-latency stream processing
- **Amazon DynamoDB** - NoSQL database for results storage
- **Infrastructure as Code** - Terraform for automated provisioning
- **CI/CD Pipeline** - GitHub Actions for automated deployments

## Prerequisites

### Required Tools
- **AWS CLI** v2.x or later
- **Terraform** v1.0 or later
- **Java** 11 or later
- **Maven** 3.6 or later
- **Git** (for version control)

### AWS Prerequisites
1. **AWS Account** with appropriate permissions
2. **AWS Credentials** configured locally
3. **S3 Bucket** for Terraform state (optional but recommended)
4. **AWS Certification** - Associate or Professional level in:
   - Data Analytics
   - DevOps
   - Solutions Architect

### Required AWS Permissions
Your AWS user/role needs the following permissions:
- VPC, Subnet, Security Group, and NAT Gateway management
- IAM Role and Policy management
- MSK cluster management
- EMR cluster management
- Kinesis Data Analytics application management
- DynamoDB table management
- S3 bucket management
- CloudWatch metrics and alarms management

## Quick Start

### 1. Clone and Setup
```bash
git clone <repository-url>
cd aws-streaming-demo
```

### 2. Configure Environment
```bash
export ENVIRONMENT=demo
export AWS_REGION=us-east-1
export AWS_PROFILE=your-profile  # if using named profiles
```

### 3. One-Click Deployment
```bash
./scripts/deploy-all.sh
```

This script will:
- Build all applications
- Deploy infrastructure with Terraform
- Upload application artifacts
- Deploy and start applications
- Configure monitoring
- Start data generation

### 4. Monitor Deployment
- **CloudWatch Dashboard**: Check the output for dashboard URL
- **EMR Cluster**: Monitor in AWS EMR console
- **Flink Application**: Monitor in Kinesis Data Analytics console
- **DynamoDB**: Check tables for incoming data

## Manual Deployment Steps

If you prefer manual deployment or need to troubleshoot:

### Step 1: Build Applications
```bash
./scripts/build-all.sh
```

### Step 2: Deploy Infrastructure
```bash
cd infrastructure
terraform init
terraform plan -var="environment=$ENVIRONMENT" -var="aws_region=$AWS_REGION"
terraform apply -var="environment=$ENVIRONMENT" -var="aws_region=$AWS_REGION"
```

### Step 3: Upload Artifacts
```bash
# Get bucket names from Terraform outputs
terraform output -json > ../infrastructure-outputs.json

# Upload JARs to S3
aws s3 cp kafka-producer/target/kafka-producer-1.0-SNAPSHOT.jar s3://BUCKET_NAME/artifacts/
aws s3 cp spark-jobs/target/spark-streaming-jobs-1.0-SNAPSHOT.jar s3://BUCKET_NAME/artifacts/
aws s3 cp flink-applications/target/flink-streaming-apps-1.0-SNAPSHOT.jar s3://BUCKET_NAME/artifacts/
```

### Step 4: Start Applications
```bash
# Get infrastructure details
EMR_CLUSTER_ID=$(jq -r '.emr_cluster_id.value' infrastructure-outputs.json)
FLINK_APP_NAME=$(jq -r '.flink_application_name.value' infrastructure-outputs.json)

# Start Spark job on EMR
aws emr add-steps --cluster-id $EMR_CLUSTER_ID --steps file://spark-step.json

# Start Flink application
aws kinesisanalyticsv2 start-application --application-name $FLINK_APP_NAME
```

### Step 5: Generate Data
```bash
# Start Kafka producer
./kafka-producer/run-producer.sh --bootstrap-servers BOOTSTRAP_SERVERS --iam
```

## Configuration Options

### Infrastructure Configuration
Edit `infrastructure/variables.tf` to customize:
- Instance types and sizes
- VPC CIDR blocks
- DynamoDB billing mode
- Monitoring settings

### Application Configuration
Each application can be configured via command-line arguments:

**Kafka Producer:**
```bash
--bootstrap-servers: Kafka bootstrap servers
--topic: Kafka topic name
--rate: Events per second
--duration: Duration in minutes
--iam: Use IAM authentication
```

**Spark Jobs:**
```bash
--kafka-bootstrap-servers: Kafka servers
--kafka-topic: Topic to consume from
--dynamo-table: DynamoDB table name
--aws-region: AWS region
--checkpoint-location: Checkpoint directory
```

**Flink Applications:**
```bash
kafka.bootstrap.servers: Kafka servers
kafka.topic: Topic to consume from
dynamo.table.name: DynamoDB table name
aws.region: AWS region
```

## Monitoring and Troubleshooting

### CloudWatch Monitoring
- **Dashboard**: View real-time metrics and performance
- **Alarms**: Automated alerts for system health
- **Logs**: Application and infrastructure logs

### Key Metrics to Monitor
- **MSK**: Message throughput, consumer lag
- **EMR**: Cluster health, job progress
- **Flink**: Processing rate, checkpointing
- **DynamoDB**: Read/write capacity, throttling

### Common Issues and Solutions

**EMR Cluster Issues:**
- Check security groups and subnet configuration
- Verify IAM roles and permissions
- Monitor resource utilization

**Flink Application Issues:**
- Check VPC configuration and connectivity
- Verify Kafka connectivity and permissions
- Monitor checkpointing and state

**DynamoDB Issues:**
- Check capacity modes and scaling
- Monitor throttling metrics
- Verify IAM permissions

### Log Locations
- **EMR**: `/mnt/var/log/` on cluster nodes
- **Flink**: CloudWatch logs group `/aws/kinesis-analytics/APP_NAME`
- **MSK**: CloudWatch logs group `/aws/msk/CLUSTER_NAME`

## Security Considerations

### Network Security
- All resources deployed in private subnets
- NAT gateways for outbound internet access
- Security groups with minimal required access
- VPC endpoints for AWS service access

### Encryption
- MSK cluster with encryption in transit and at rest
- DynamoDB encryption at rest with KMS
- S3 bucket encryption for logs and artifacts

### IAM Security
- Least privilege access policies
- Service-specific roles
- Cross-service permissions properly scoped

### Monitoring Security
- CloudTrail for API call logging
- VPC Flow Logs for network monitoring
- CloudWatch for security metric alerting

## Cost Optimization

### Resource Right-Sizing
- Use appropriate instance types for workload
- Configure auto-scaling for variable loads
- Consider Spot instances for EMR workers

### Storage Optimization
- DynamoDB on-demand pricing for variable workloads
- S3 lifecycle policies for log retention
- Compress data streams when possible

### Monitoring Costs
- Use AWS Cost Explorer for cost analysis
- Set up billing alerts and budgets
- Tag resources for cost allocation

## Cleanup

To avoid ongoing charges, clean up resources when done:

```bash
./scripts/cleanup.sh
```

This will:
- Stop all running applications
- Terminate EMR clusters
- Empty S3 buckets
- Destroy infrastructure with Terraform
- Clean up local artifacts

## Next Steps

1. **Scale Testing**: Increase data generation rates
2. **Custom Analytics**: Modify processing logic
3. **Integration**: Connect to other AWS services
4. **Production**: Implement additional security and monitoring
5. **Cost Optimization**: Fine-tune resource allocation

## Support

For issues and questions:
1. Check CloudWatch logs for error details
2. Review AWS service documentation
3. Use AWS support channels if needed
4. Leverage AWS Well-Architected Framework guidelines

## References

- [Amazon MSK Documentation](https://docs.aws.amazon.com/msk/)
- [Amazon EMR Documentation](https://docs.aws.amazon.com/emr/)
- [Amazon Kinesis Data Analytics Documentation](https://docs.aws.amazon.com/kinesisanalytics/)
- [Amazon DynamoDB Documentation](https://docs.aws.amazon.com/dynamodb/)
- [Terraform AWS Provider Documentation](https://registry.terraform.io/providers/hashicorp/aws/latest/docs)
