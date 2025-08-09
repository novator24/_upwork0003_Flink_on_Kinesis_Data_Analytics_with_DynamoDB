#!/bin/bash

# AWS Streaming Demo - Complete Deployment Script

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Configuration
ENVIRONMENT=${ENVIRONMENT:-demo}
AWS_REGION=${AWS_REGION:-us-east-1}
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo -e "${GREEN}AWS Streaming Data Processing Demo - Deployment${NC}"
echo "=================================================="
echo "Environment: $ENVIRONMENT"
echo "AWS Region: $AWS_REGION"
echo "Project Root: $PROJECT_ROOT"
echo ""

# Function to print status
print_status() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Check prerequisites
check_prerequisites() {
    print_status "Checking prerequisites..."
    
    # Check AWS CLI
    if ! command -v aws &> /dev/null; then
        print_error "AWS CLI is required but not installed"
        exit 1
    fi
    
    # Check Terraform
    if ! command -v terraform &> /dev/null; then
        print_error "Terraform is required but not installed"
        exit 1
    fi
    
    # Check Maven
    if ! command -v mvn &> /dev/null; then
        print_error "Maven is required but not installed"
        exit 1
    fi
    
    # Check Java
    if ! command -v java &> /dev/null; then
        print_error "Java is required but not installed"
        exit 1
    fi
    
    # Check AWS credentials
    if ! aws sts get-caller-identity &> /dev/null; then
        print_error "AWS credentials not configured"
        exit 1
    fi
    
    print_status "All prerequisites satisfied"
}

# Build applications
build_applications() {
    print_status "Building applications..."
    
    # Build Kafka Producer
    print_status "Building Kafka Producer..."
    cd "$PROJECT_ROOT/kafka-producer"
    mvn clean package -q
    
    # Build Spark Jobs
    print_status "Building Spark Jobs..."
    cd "$PROJECT_ROOT/spark-jobs"
    mvn clean package -q
    
    # Build Flink Applications
    print_status "Building Flink Applications..."
    cd "$PROJECT_ROOT/flink-applications"
    mvn clean package -q
    
    cd "$PROJECT_ROOT"
    print_status "All applications built successfully"
}

# Deploy infrastructure
deploy_infrastructure() {
    print_status "Deploying infrastructure with Terraform..."
    
    cd "$PROJECT_ROOT/infrastructure"
    
    # Initialize Terraform
    terraform init
    
    # Plan deployment
    terraform plan \
        -var="environment=$ENVIRONMENT" \
        -var="aws_region=$AWS_REGION" \
        -out=tfplan
    
    # Apply infrastructure
    terraform apply -auto-approve tfplan
    
    # Save outputs
    terraform output -json > ../infrastructure-outputs.json
    
    cd "$PROJECT_ROOT"
    print_status "Infrastructure deployed successfully"
}

# Upload artifacts
upload_artifacts() {
    print_status "Uploading application artifacts..."
    
    # Get S3 bucket from Terraform outputs
    if [ -f "infrastructure-outputs.json" ]; then
        EMR_BUCKET=$(jq -r '.emr_s3_bucket_name.value // "demo-emr-logs"' infrastructure-outputs.json)
        FLINK_BUCKET=$(jq -r '.flink_s3_bucket_name.value // "demo-flink-apps"' infrastructure-outputs.json)
    else
        print_warning "Infrastructure outputs not found, using default bucket names"
        EMR_BUCKET="$ENVIRONMENT-emr-logs"
        FLINK_BUCKET="$ENVIRONMENT-flink-apps"
    fi
    
    # Upload Kafka Producer JAR
    aws s3 cp kafka-producer/target/kafka-producer-1.0-SNAPSHOT.jar \
        s3://$EMR_BUCKET/artifacts/kafka-producer/
    
    # Upload Spark Jobs JAR
    aws s3 cp spark-jobs/target/spark-streaming-jobs-1.0-SNAPSHOT.jar \
        s3://$EMR_BUCKET/artifacts/spark-jobs/
    
    # Upload Flink Application JAR
    aws s3 cp flink-applications/target/flink-streaming-apps-1.0-SNAPSHOT.jar \
        s3://$FLINK_BUCKET/flink-streaming-app.jar
    
    print_status "Artifacts uploaded successfully"
}

# Deploy applications
deploy_applications() {
    print_status "Deploying applications..."
    
    if [ ! -f "infrastructure-outputs.json" ]; then
        print_error "Infrastructure outputs not found. Deploy infrastructure first."
        exit 1
    fi
    
    # Get infrastructure details
    EMR_CLUSTER_ID=$(jq -r '.emr_cluster_id.value' infrastructure-outputs.json)
    FLINK_APP_NAME=$(jq -r '.flink_application_name.value' infrastructure-outputs.json)
    MSK_BOOTSTRAP_SERVERS=$(jq -r '.msk_bootstrap_brokers_tls.value' infrastructure-outputs.json)
    
    print_status "EMR Cluster ID: $EMR_CLUSTER_ID"
    print_status "Flink App Name: $FLINK_APP_NAME"
    
    # Add Spark job step to EMR
    print_status "Adding Spark streaming step to EMR..."
    aws emr add-steps --cluster-id $EMR_CLUSTER_ID \
        --steps '[{
            "Name": "Spark Streaming Job",
            "ActionOnFailure": "CONTINUE",
            "HadoopJarStep": {
                "Jar": "command-runner.jar",
                "Args": [
                    "spark-submit",
                    "--class", "com.aws.demo.spark.StreamingJob",
                    "--master", "yarn",
                    "--deploy-mode", "cluster",
                    "--conf", "spark.sql.adaptive.enabled=true",
                    "/home/hadoop/spark-streaming-jobs-1.0-SNAPSHOT.jar",
                    "--kafka-bootstrap-servers", "'$MSK_BOOTSTRAP_SERVERS'",
                    "--kafka-topic", "streaming-events",
                    "--dynamo-table", "'$ENVIRONMENT'-streaming-results",
                    "--aws-region", "'$AWS_REGION'"
                ]
            }
        }]'
    
    # Start Flink application
    print_status "Starting Flink application..."
    aws kinesisanalyticsv2 start-application \
        --application-name $FLINK_APP_NAME \
        --run-configuration '{
            "ApplicationRestoreConfiguration": {
                "ApplicationRestoreType": "SKIP_RESTORE_FROM_SNAPSHOT"
            }
        }' || print_warning "Flink application may already be running"
    
    print_status "Applications deployed successfully"
}

# Setup monitoring
setup_monitoring() {
    print_status "Setting up monitoring and alerting..."
    
    # Create CloudWatch dashboard URL
    DASHBOARD_URL="https://$AWS_REGION.console.aws.amazon.com/cloudwatch/home?region=$AWS_REGION#dashboards:name=$ENVIRONMENT-streaming-dashboard"
    
    print_status "CloudWatch Dashboard: $DASHBOARD_URL"
    
    # Test SNS notifications
    SNS_TOPIC_ARN=$(jq -r '.sns_topic_arn.value // ""' infrastructure-outputs.json)
    if [ -n "$SNS_TOPIC_ARN" ]; then
        aws sns publish \
            --topic-arn $SNS_TOPIC_ARN \
            --message "AWS Streaming Demo deployment completed successfully for environment: $ENVIRONMENT"
    fi
    
    print_status "Monitoring setup completed"
}

# Start data generation
start_data_generation() {
    print_status "Starting data generation..."
    
    MSK_BOOTSTRAP_SERVERS=$(jq -r '.msk_bootstrap_brokers_tls.value' infrastructure-outputs.json)
    
    print_status "Starting Kafka producer in background..."
    nohup ./kafka-producer/run-producer.sh \
        --bootstrap-servers "$MSK_BOOTSTRAP_SERVERS" \
        --topic streaming-events \
        --rate 50 \
        --duration 60 \
        --iam > kafka-producer.log 2>&1 &
    
    print_status "Data generation started (check kafka-producer.log for details)"
}

# Verify deployment
verify_deployment() {
    print_status "Verifying deployment..."
    
    # Check EMR cluster status
    EMR_CLUSTER_ID=$(jq -r '.emr_cluster_id.value' infrastructure-outputs.json)
    EMR_STATUS=$(aws emr describe-cluster --cluster-id $EMR_CLUSTER_ID --query 'Cluster.Status.State' --output text)
    print_status "EMR Cluster Status: $EMR_STATUS"
    
    # Check Flink application status
    FLINK_APP_NAME=$(jq -r '.flink_application_name.value' infrastructure-outputs.json)
    FLINK_STATUS=$(aws kinesisanalyticsv2 describe-application --application-name $FLINK_APP_NAME --query 'ApplicationDetail.ApplicationStatus' --output text)
    print_status "Flink Application Status: $FLINK_STATUS"
    
    # Check DynamoDB tables
    DYNAMO_TABLES=$(jq -r '.dynamodb_table_names.value[]' infrastructure-outputs.json)
    for table in $DYNAMO_TABLES; do
        TABLE_STATUS=$(aws dynamodb describe-table --table-name $table --query 'Table.TableStatus' --output text)
        print_status "DynamoDB Table $table Status: $TABLE_STATUS"
    done
    
    print_status "Deployment verification completed"
}

# Main deployment flow
main() {
    echo "Starting deployment process..."
    echo ""
    
    check_prerequisites
    build_applications
    deploy_infrastructure
    upload_artifacts
    deploy_applications
    setup_monitoring
    start_data_generation
    verify_deployment
    
    echo ""
    echo -e "${GREEN}🎉 Deployment completed successfully!${NC}"
    echo ""
    echo "Next steps:"
    echo "1. Monitor the CloudWatch dashboard for real-time metrics"
    echo "2. Check DynamoDB tables for processed data"
    echo "3. Review EMR and Flink application logs"
    echo "4. Scale resources as needed based on workload"
    echo ""
    echo "Useful commands:"
    echo "  - Check infrastructure: terraform output -json"
    echo "  - Monitor EMR: aws emr describe-cluster --cluster-id <cluster-id>"
    echo "  - Monitor Flink: aws kinesisanalyticsv2 describe-application --application-name <app-name>"
    echo "  - View logs: aws logs describe-log-groups --log-group-name-prefix /aws/"
}

# Run main function
main "$@"
