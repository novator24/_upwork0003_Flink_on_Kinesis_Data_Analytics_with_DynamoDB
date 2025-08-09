#!/bin/bash

# AWS Streaming Demo - Cleanup Script

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

ENVIRONMENT=${ENVIRONMENT:-demo}
AWS_REGION=${AWS_REGION:-us-east-1}
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo -e "${YELLOW}⚠️  AWS Streaming Demo - Cleanup${NC}"
echo "=================================================="
echo "Environment: $ENVIRONMENT"
echo "AWS Region: $AWS_REGION"
echo ""
echo -e "${RED}WARNING: This will destroy all resources!${NC}"
echo ""

# Confirmation prompt
read -p "Are you sure you want to cleanup all resources? (type 'yes' to confirm): " -r
if [[ ! $REPLY =~ ^yes$ ]]; then
    echo "Cleanup cancelled."
    exit 1
fi

echo ""
echo -e "${GREEN}Starting cleanup process...${NC}"

# Stop Flink applications
if [ -f "$PROJECT_ROOT/infrastructure-outputs.json" ]; then
    echo "Stopping Flink applications..."
    FLINK_APP_NAME=$(jq -r '.flink_application_name.value // ""' infrastructure-outputs.json)
    if [ -n "$FLINK_APP_NAME" ]; then
        aws kinesisanalyticsv2 stop-application \
            --application-name $FLINK_APP_NAME || echo "Flink app may already be stopped"
    fi
fi

# Terminate EMR clusters
echo "Terminating EMR clusters..."
aws emr list-clusters --active --query 'Clusters[?Name==`'$ENVIRONMENT'-spark-cluster`].Id' --output text | \
while read cluster_id; do
    if [ -n "$cluster_id" ]; then
        echo "Terminating EMR cluster: $cluster_id"
        aws emr terminate-clusters --cluster-ids $cluster_id
    fi
done

# Empty and delete S3 buckets
echo "Cleaning up S3 buckets..."
aws s3 ls | grep "$ENVIRONMENT" | awk '{print $3}' | \
while read bucket; do
    echo "Emptying bucket: $bucket"
    aws s3 rm s3://$bucket --recursive || true
done

# Destroy infrastructure with Terraform
echo "Destroying infrastructure with Terraform..."
cd "$PROJECT_ROOT/infrastructure"

if [ -f "terraform.tfstate" ] || [ -f ".terraform/terraform.tfstate" ]; then
    terraform destroy -auto-approve \
        -var="environment=$ENVIRONMENT" \
        -var="aws_region=$AWS_REGION" || echo "Some resources may require manual cleanup"
else
    echo "No Terraform state found, skipping terraform destroy"
fi

cd "$PROJECT_ROOT"

# Clean up local artifacts
echo "Cleaning up local build artifacts..."
find . -name "target" -type d -exec rm -rf {} + 2>/dev/null || true
find . -name "*.log" -type f -delete 2>/dev/null || true
rm -f infrastructure-outputs.json 2>/dev/null || true

echo ""
echo -e "${GREEN}🧹 Cleanup completed!${NC}"
echo ""
echo "Manual cleanup may be required for:"
echo "  - CloudWatch log groups (will be deleted automatically after retention period)"
echo "  - IAM roles with dependencies"
echo "  - S3 buckets with versioning enabled"
echo "  - VPC endpoints that may still be in use"
