package com.aws.demo.flink;

import com.aws.demo.flink.functions.EventDeserializer;
import com.aws.demo.flink.functions.DynamoDBSink;
import com.aws.demo.flink.functions.FraudDetectionFunction;
import com.aws.demo.flink.functions.SessionWindowFunction;
import com.aws.demo.flink.model.StreamingEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.EventTimeSessionWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Properties;

/**
 * Main Flink streaming application for real-time event processing
 */
public class StreamingApp {
    private static final Logger LOG = LoggerFactory.getLogger(StreamingApp.class);

    public static void main(String[] args) throws Exception {
        // Parse command line parameters
        final ParameterTool params = ParameterTool.fromArgs(args);
        
        // Set up the streaming execution environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // Enable checkpointing for fault tolerance
        env.enableCheckpointing(60000, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30000);
        env.getCheckpointConfig().setCheckpointTimeout(300000);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        
        // Set restart strategy
        env.setRestartStrategy(RestartStrategies.failureRateRestart(
            3, // max failures per interval
            Duration.ofMinutes(5), // failure rate interval
            Duration.ofMinutes(1) // delay between restarts
        ));

        // Make parameters available in the web interface
        env.getConfig().setGlobalJobParameters(params);

        LOG.info("Starting Flink Streaming Application with parameters: {}", params.toMap());

        // Configure Kafka source
        KafkaSource<String> kafkaSource = createKafkaSource(params);
        
        // Read from Kafka and deserialize events
        DataStream<String> kafkaStream = env.fromSource(
            kafkaSource,
            WatermarkStrategy.noWatermarks(),
            "Kafka Source"
        );

        // Parse and validate events
        DataStream<StreamingEvent> events = kafkaStream
            .map(new EventDeserializer())
            .name("Event Deserializer")
            .filter(event -> event != null)
            .name("Valid Events Filter");

        // Assign watermarks for event time processing
        DataStream<StreamingEvent> eventsWithWatermarks = events
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<StreamingEvent>forBoundedOutOfOrderness(Duration.ofMinutes(1))
                    .withTimestampAssigner((event, timestamp) -> event.getTimestamp().toEpochMilli())
            );

        // Real-time fraud detection
        DataStream<StreamingEvent> fraudAlerts = eventsWithWatermarks
            .keyBy(StreamingEvent::getUserId)
            .process(new FraudDetectionFunction())
            .name("Fraud Detection");

        // Session analytics with event-time session windows
        DataStream<String> sessionMetrics = eventsWithWatermarks
            .keyBy(event -> event.getUserId() + "_" + event.getSessionId())
            .window(EventTimeSessionWindows.withGap(Time.minutes(30)))
            .process(new SessionWindowFunction())
            .name("Session Analytics");

        // Real-time aggregations (tumbling windows)
        DataStream<String> realTimeMetrics = eventsWithWatermarks
            .keyBy(StreamingEvent::getEventType)
            .window(org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows.of(Time.minutes(1)))
            .aggregate(new com.aws.demo.flink.functions.EventCountAggregator())
            .name("Real-time Metrics");

        // Write results to DynamoDB
        String dynamoTableName = params.get("dynamo.table.name", "demo-streaming-results");
        String awsRegion = params.get("aws.region", "us-east-1");

        // Write fraud alerts
        fraudAlerts
            .filter(event -> "FRAUD_ALERT".equals(event.getEventType()))
            .addSink(new DynamoDBSink(dynamoTableName + "-fraud-alerts", awsRegion))
            .name("Fraud Alerts to DynamoDB");

        // Write session metrics
        sessionMetrics
            .addSink(new DynamoDBSink(dynamoTableName + "-sessions", awsRegion))
            .name("Session Metrics to DynamoDB");

        // Write real-time metrics
        realTimeMetrics
            .addSink(new DynamoDBSink(dynamoTableName + "-metrics", awsRegion))
            .name("Real-time Metrics to DynamoDB");

        // Write all processed events
        eventsWithWatermarks
            .addSink(new DynamoDBSink(dynamoTableName, awsRegion))
            .name("All Events to DynamoDB");

        // Execute the streaming job
        env.execute("AWS Flink Streaming Application");
    }

    private static KafkaSource<String> createKafkaSource(ParameterTool params) {
        String bootstrapServers = params.get("kafka.bootstrap.servers", "localhost:9092");
        String topic = params.get("kafka.topic", "streaming-events");
        String groupId = params.get("kafka.group.id", "flink-streaming-app");
        boolean useIAM = params.getBoolean("kafka.use.iam", false);

        Properties kafkaProps = new Properties();
        if (useIAM) {
            kafkaProps.setProperty("security.protocol", "SASL_SSL");
            kafkaProps.setProperty("sasl.mechanism", "AWS_MSK_IAM");
            kafkaProps.setProperty("sasl.jaas.config", 
                "software.amazon.msk.auth.iam.IAMLoginModule required;");
            kafkaProps.setProperty("sasl.client.callback.handler.class", 
                "software.amazon.msk.auth.iam.IAMClientCallbackHandler");
        }

        return KafkaSource.<String>builder()
            .setBootstrapServers(bootstrapServers)
            .setTopics(topic)
            .setGroupId(groupId)
            .setStartingOffsets(OffsetsInitializer.latest())
            .setValueOnlyDeserializer(new SimpleStringSchema())
            .setProperties(kafkaProps)
            .build();
    }
}
