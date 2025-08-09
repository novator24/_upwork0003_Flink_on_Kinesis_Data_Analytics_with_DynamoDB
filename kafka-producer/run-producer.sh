#!/bin/bash

# AWS Kafka Producer Demo - Runner Script

set -e

# Default configuration
BOOTSTRAP_SERVERS="localhost:9092"
TOPIC="streaming-events"
RATE=10
DURATION=60
USE_IAM=false

# Parse command line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        -b|--bootstrap-servers)
            BOOTSTRAP_SERVERS="$2"
            shift 2
            ;;
        -t|--topic)
            TOPIC="$2"
            shift 2
            ;;
        -r|--rate)
            RATE="$2"
            shift 2
            ;;
        -d|--duration)
            DURATION="$2"
            shift 2
            ;;
        --iam)
            USE_IAM=true
            shift
            ;;
        -h|--help)
            echo "Usage: $0 [OPTIONS]"
            echo "Options:"
            echo "  -b, --bootstrap-servers  Kafka bootstrap servers (default: localhost:9092)"
            echo "  -t, --topic             Kafka topic name (default: streaming-events)"
            echo "  -r, --rate              Events per second (default: 10)"
            echo "  -d, --duration          Duration in minutes (default: 60)"
            echo "  --iam                   Use IAM authentication for MSK"
            echo "  -h, --help              Show this help message"
            exit 0
            ;;
        *)
            echo "Unknown option: $1"
            exit 1
            ;;
    esac
done

# Create logs directory if it doesn't exist
mkdir -p logs

# Build the project if needed
if [ ! -f target/kafka-producer-1.0-SNAPSHOT.jar ]; then
    echo "Building Kafka producer..."
    mvn clean package -q
fi

echo "Starting Kafka producer with configuration:"
echo "  Bootstrap servers: $BOOTSTRAP_SERVERS"
echo "  Topic: $TOPIC"
echo "  Rate: $RATE events/second"
echo "  Duration: $DURATION minutes"
echo "  Use IAM: $USE_IAM"
echo ""

# Build the command
CMD="java -jar target/kafka-producer-1.0-SNAPSHOT.jar"
CMD="$CMD --bootstrap-servers $BOOTSTRAP_SERVERS"
CMD="$CMD --topic $TOPIC"
CMD="$CMD --rate $RATE"
CMD="$CMD --duration $DURATION"

if [ "$USE_IAM" = true ]; then
    CMD="$CMD --iam"
fi

# Run the producer
echo "Running: $CMD"
exec $CMD
