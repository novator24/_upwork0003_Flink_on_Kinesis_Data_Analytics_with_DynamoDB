# API Reference

## Overview

This document provides API reference for interacting with the AWS Streaming Data Processing Demo components.

## Kafka Producer API

### StreamingDataProducer

Main class for generating streaming events to Kafka.

#### Constructor
```java
StreamingDataProducer(String bootstrapServers, String topic, boolean useIAM)
```

#### Methods

**startProducing(int eventsPerSecond, long durationMinutes)**
- Starts producing events at specified rate
- Parameters:
  - `eventsPerSecond`: Events generation rate
  - `durationMinutes`: How long to run
- Returns: void

**generateEvent()**
- Creates a sample streaming event
- Returns: `StreamingEvent`

### Command Line Interface
```bash
java -jar kafka-producer.jar [OPTIONS]

Options:
  -b, --bootstrap-servers  Kafka bootstrap servers
  -t, --topic             Kafka topic name  
  -r, --rate              Events per second (default: 10)
  -d, --duration          Duration in minutes (default: 60)
  -i, --iam               Use IAM authentication for MSK
  -h, --help              Show help
```

## Spark Jobs API

### StreamingJob

Main Spark Structured Streaming job for processing Kafka events.

#### Configuration Parameters
```bash
--kafka-bootstrap-servers: Kafka servers
--kafka-topic: Topic to consume from
--dynamo-table: DynamoDB table name
--aws-region: AWS region
--checkpoint-location: Checkpoint directory
```

#### Key Functions

**readFromKafka(SparkSession, JobConfig)**
- Reads streaming data from Kafka
- Returns: `DataFrame`

**processEvents(DataFrame)**
- Processes and enriches events
- Returns: `DataFrame`

**writeToDynamoDB(DataFrame, JobConfig)**
- Writes processed data to DynamoDB
- Returns: `StreamingQuery`

### BatchJob

Batch processing jobs for historical analysis.

#### Job Types
- `daily-aggregation`: Daily metrics calculation
- `user-analytics`: User behavior analysis  
- `cohort-analysis`: Cohort retention analysis
- `data-quality`: Data quality validation

#### Configuration Parameters
```bash
--source-table: Source DynamoDB table
--target-table: Target DynamoDB table
--aws-region: AWS region
--s3-output: S3 output path
--start-date: Analysis start date (YYYY-MM-DD)
--end-date: Analysis end date (YYYY-MM-DD)
--job-type: Type of batch job to run
```

## Flink Applications API

### StreamingApp

Main Flink application for low-latency stream processing.

#### Configuration Parameters
```bash
kafka.bootstrap.servers: Kafka servers
kafka.topic: Topic to consume from
kafka.group.id: Consumer group ID
kafka.use.iam: Use IAM authentication (true/false)
dynamo.table.name: DynamoDB table name
aws.region: AWS region
```

#### Key Components

**EventDeserializer**
- Deserializes JSON events from Kafka
- Input: String (JSON)
- Output: `StreamingEvent`

**FraudDetectionFunction**
- Detects fraudulent patterns in real-time
- Windowing: Keyed state with timers
- Output: Fraud alerts

**SessionWindowFunction**
- Analyzes user sessions using event-time windows
- Window: Session gaps of 30 minutes
- Output: Session metrics

**DynamoDBSink**
- Writes processed events to DynamoDB
- Batch size: 25 items
- Retry logic: Exponential backoff

## DynamoDB Schema

### Table: streaming-results

**Primary Key:**
- Partition Key: `partition_key` (String)
- Sort Key: `sort_key` (String)

**Attributes:**
- `event_id` (String): Unique event identifier
- `user_id` (String): User identifier
- `session_id` (String): Session identifier
- `event_type` (String): Type of event
- `timestamp` (Number): Event timestamp (epoch seconds)
- `ip_address` (String): Client IP address
- `user_agent` (String): Browser user agent
- `country` (String): Country code
- `device_type` (String): Device type (mobile/desktop)
- `properties` (Map): Event-specific properties
- `processing_timestamp` (Number): When event was processed
- `ttl` (Number): Time-to-live for automatic deletion

**Global Secondary Indexes:**
1. `timestamp-index`: Query by partition_key and timestamp
2. `event-type-index`: Query by event_type and timestamp

### Table: user-sessions

**Primary Key:**
- Partition Key: `user_id` (String)
- Sort Key: `session_id` (String)

**Attributes:**
- `session_start_time` (Number): Session start timestamp
- `session_end_time` (Number): Session end timestamp
- `total_events` (Number): Total events in session
- `unique_event_types` (Number): Number of unique event types
- `event_sequence` (List): Sequence of event types
- `session_revenue` (Number): Revenue generated in session
- `ttl` (Number): Time-to-live

**Global Secondary Indexes:**
1. `session-time-index`: Query by user_id and session_start_time

### Table: metrics

**Primary Key:**
- Partition Key: `metric_name` (String)
- Sort Key: `time_bucket` (String)

**Attributes:**
- `window_start` (String): Window start time
- `window_end` (String): Window end time
- `event_type` (String): Event type
- `country` (String): Country code
- `device_type` (String): Device type
- `event_count` (Number): Number of events
- `unique_users` (Number): Number of unique users
- `unique_sessions` (Number): Number of unique sessions
- `avg_purchase_amount` (Number): Average purchase amount
- `total_revenue` (Number): Total revenue
- `ttl` (Number): Time-to-live

## REST API Endpoints (Future Enhancement)

The following endpoints would be available if a REST API layer is added:

### Events API

**GET /api/v1/events**
- Query processed events
- Parameters: user_id, event_type, start_time, end_time
- Response: List of events

**GET /api/v1/events/{event_id}**
- Get specific event details
- Response: Event object

### Metrics API

**GET /api/v1/metrics/realtime**
- Get real-time metrics
- Parameters: metric_type, time_range
- Response: Metrics data

**GET /api/v1/metrics/aggregated**
- Get aggregated metrics
- Parameters: aggregation_type, start_date, end_date
- Response: Aggregated metrics

### Users API

**GET /api/v1/users/{user_id}/sessions**
- Get user session history
- Response: List of sessions

**GET /api/v1/users/{user_id}/analytics**
- Get user behavior analytics
- Response: User analytics data

## Monitoring APIs

### CloudWatch Metrics

**Custom Metrics Namespace:** `StreamingDemo/Application`

**Available Metrics:**
- `EventsProcessed`: Number of events processed
- `ProcessingLatency`: End-to-end processing latency
- `ErrorRate`: Rate of processing errors
- `ThroughputPerSecond`: Events processed per second

**Dimensions:**
- `Environment`: demo, staging, production
- `Component`: kafka-producer, spark-job, flink-app
- `EventType`: purchase, page_view, user_login, etc.

### Health Check Endpoints

**Kafka Producer Health:**
```bash
curl http://localhost:8080/health
```

**Spark Job Health:**
```bash
# Check via Spark UI
curl http://emr-master:4040/api/v1/applications
```

**Flink Application Health:**
```bash
# Check via Kinesis Data Analytics console or CLI
aws kinesisanalyticsv2 describe-application --application-name APP_NAME
```

## Error Codes and Troubleshooting

### Common Error Codes

**E001**: Kafka connection timeout
- Solution: Check MSK cluster status and security groups

**E002**: DynamoDB throttling
- Solution: Increase capacity or use on-demand billing

**E003**: Flink checkpoint failure
- Solution: Check S3 permissions and storage capacity

**E004**: Spark job OOM error
- Solution: Increase executor memory or reduce batch size

**E005**: IAM permission denied
- Solution: Review IAM policies and resource permissions

### Debug Commands

**Check Kafka connectivity:**
```bash
kafka-topics.sh --bootstrap-server $BOOTSTRAP_SERVERS --list
```

**Check DynamoDB table status:**
```bash
aws dynamodb describe-table --table-name TABLE_NAME
```

**Check EMR cluster status:**
```bash
aws emr describe-cluster --cluster-id CLUSTER_ID
```

**Check Flink application logs:**
```bash
aws logs get-log-events --log-group-name /aws/kinesis-analytics/APP_NAME
```

## Performance Tuning

### Kafka Producer Tuning
```java
props.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768);
props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
```

### Spark Tuning
```bash
--conf spark.sql.adaptive.enabled=true
--conf spark.sql.adaptive.coalescePartitions.enabled=true
--conf spark.dynamicAllocation.enabled=true
```

### Flink Tuning
```bash
env.enableCheckpointing(60000);
env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30000);
env.setParallelism(4);
```

This API reference provides the foundation for interacting with all components of the streaming data processing system.
