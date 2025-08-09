#!/bin/bash

# AWS Streaming Demo - Build All Applications Script

set -e

# Colors for output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo -e "${GREEN}Building all applications...${NC}"
echo "Project Root: $PROJECT_ROOT"
echo ""

# Build Kafka Producer
echo -e "${YELLOW}Building Kafka Producer...${NC}"
cd "$PROJECT_ROOT/kafka-producer"
mvn clean package
echo ""

# Build Spark Jobs
echo -e "${YELLOW}Building Spark Jobs...${NC}"
cd "$PROJECT_ROOT/spark-jobs"
mvn clean package
echo ""

# Build Flink Applications
echo -e "${YELLOW}Building Flink Applications...${NC}"
cd "$PROJECT_ROOT/flink-applications"
mvn clean package
echo ""

cd "$PROJECT_ROOT"
echo -e "${GREEN}✅ All applications built successfully!${NC}"
echo ""
echo "Generated artifacts:"
echo "  - kafka-producer/target/kafka-producer-1.0-SNAPSHOT.jar"
echo "  - spark-jobs/target/spark-streaming-jobs-1.0-SNAPSHOT.jar"
echo "  - flink-applications/target/flink-streaming-apps-1.0-SNAPSHOT.jar"
