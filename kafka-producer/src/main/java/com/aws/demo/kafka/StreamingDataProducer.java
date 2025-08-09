package com.aws.demo.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.commons.cli.*;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.msk.auth.iam.IAMClientCallbackHandler;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Kafka producer for generating streaming data for AWS demo
 */
public class StreamingDataProducer {
    private static final Logger logger = LoggerFactory.getLogger(StreamingDataProducer.class);
    
    private final KafkaProducer<String, String> producer;
    private final ObjectMapper objectMapper;
    private final String topic;
    private final Random random = new Random();
    
    // Sample data for generating realistic events
    private static final String[] EVENT_TYPES = {
        "user_login", "user_logout", "page_view", "purchase", "cart_add", 
        "search", "click", "impression", "video_play", "form_submit"
    };
    
    private static final String[] USER_AGENTS = {
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36",
        "Mozilla/5.0 (iPhone; CPU iPhone OS 14_7_1 like Mac OS X)"
    };
    
    private static final String[] COUNTRIES = {
        "US", "CA", "GB", "DE", "FR", "JP", "AU", "IN", "BR", "MX"
    };

    public StreamingDataProducer(String bootstrapServers, String topic, boolean useIAM) {
        this.topic = topic;
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
        
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);
        
        if (useIAM) {
            // Configure for MSK with IAM authentication
            props.put("security.protocol", "SASL_SSL");
            props.put("sasl.mechanism", "AWS_MSK_IAM");
            props.put("sasl.jaas.config", "software.amazon.msk.auth.iam.IAMLoginModule required;");
            props.put("sasl.client.callback.handler.class", IAMClientCallbackHandler.class.getName());
        }
        
        this.producer = new KafkaProducer<>(props);
        logger.info("Kafka producer initialized with bootstrap servers: {}", bootstrapServers);
    }

    public void startProducing(int eventsPerSecond, long durationMinutes) {
        logger.info("Starting to produce {} events per second for {} minutes", eventsPerSecond, durationMinutes);
        
        long startTime = System.currentTimeMillis();
        long endTime = startTime + (durationMinutes * 60 * 1000);
        long eventCount = 0;
        
        while (System.currentTimeMillis() < endTime) {
            try {
                for (int i = 0; i < eventsPerSecond; i++) {
                    StreamingEvent event = generateEvent();
                    sendEvent(event);
                    eventCount++;
                    
                    if (eventCount % 1000 == 0) {
                        logger.info("Sent {} events", eventCount);
                    }
                }
                
                // Sleep to maintain the desired rate
                Thread.sleep(1000);
                
            } catch (Exception e) {
                logger.error("Error producing events", e);
            }
        }
        
        logger.info("Finished producing {} total events", eventCount);
        close();
    }

    private StreamingEvent generateEvent() {
        StreamingEvent event = new StreamingEvent();
        event.setEventId(UUID.randomUUID().toString());
        event.setUserId("user_" + random.nextInt(10000));
        event.setSessionId(UUID.randomUUID().toString());
        event.setEventType(EVENT_TYPES[random.nextInt(EVENT_TYPES.length)]);
        event.setTimestamp(Instant.now());
        event.setIpAddress(generateRandomIP());
        event.setUserAgent(USER_AGENTS[random.nextInt(USER_AGENTS.length)]);
        event.setCountry(COUNTRIES[random.nextInt(COUNTRIES.length)]);
        event.setDeviceType(random.nextBoolean() ? "mobile" : "desktop");
        
        // Add event-specific properties
        Map<String, Object> properties = new HashMap<>();
        switch (event.getEventType()) {
            case "purchase":
                properties.put("amount", ThreadLocalRandom.current().nextDouble(10.0, 500.0));
                properties.put("currency", "USD");
                properties.put("productId", "product_" + random.nextInt(1000));
                break;
            case "page_view":
                properties.put("url", "/page/" + random.nextInt(100));
                properties.put("referrer", "https://example.com");
                break;
            case "search":
                properties.put("query", "search term " + random.nextInt(50));
                properties.put("results_count", random.nextInt(100));
                break;
            case "video_play":
                properties.put("video_id", "video_" + random.nextInt(500));
                properties.put("duration", random.nextInt(600));
                break;
            default:
                properties.put("value", random.nextInt(100));
        }
        event.setProperties(properties);
        
        return event;
    }

    private void sendEvent(StreamingEvent event) {
        try {
            String eventJson = objectMapper.writeValueAsString(event);
            String key = event.getUserId(); // Partition by user ID for better distribution
            
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, eventJson);
            
            Future<RecordMetadata> future = producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    logger.error("Failed to send event {}", event.getEventId(), exception);
                } else {
                    logger.debug("Event {} sent to partition {} at offset {}", 
                        event.getEventId(), metadata.partition(), metadata.offset());
                }
            });
            
        } catch (Exception e) {
            logger.error("Error serializing event {}", event.getEventId(), e);
        }
    }

    private String generateRandomIP() {
        return String.format("%d.%d.%d.%d", 
            random.nextInt(256), random.nextInt(256), 
            random.nextInt(256), random.nextInt(256));
    }

    public void close() {
        logger.info("Closing Kafka producer");
        producer.flush();
        producer.close();
    }

    public static void main(String[] args) {
        Options options = new Options();
        options.addOption("b", "bootstrap-servers", true, "Kafka bootstrap servers");
        options.addOption("t", "topic", true, "Kafka topic name");
        options.addOption("r", "rate", true, "Events per second (default: 10)");
        options.addOption("d", "duration", true, "Duration in minutes (default: 60)");
        options.addOption("i", "iam", false, "Use IAM authentication for MSK");
        options.addOption("h", "help", false, "Show help");

        CommandLineParser parser = new DefaultParser();
        HelpFormatter formatter = new HelpFormatter();

        try {
            CommandLine cmd = parser.parse(options, args);

            if (cmd.hasOption("help")) {
                formatter.printHelp("StreamingDataProducer", options);
                return;
            }

            String bootstrapServers = cmd.getOptionValue("bootstrap-servers", "localhost:9092");
            String topic = cmd.getOptionValue("topic", "streaming-events");
            int rate = Integer.parseInt(cmd.getOptionValue("rate", "10"));
            long duration = Long.parseLong(cmd.getOptionValue("duration", "60"));
            boolean useIAM = cmd.hasOption("iam");

            logger.info("Starting Kafka producer with configuration:");
            logger.info("  Bootstrap servers: {}", bootstrapServers);
            logger.info("  Topic: {}", topic);
            logger.info("  Rate: {} events/second", rate);
            logger.info("  Duration: {} minutes", duration);
            logger.info("  Use IAM: {}", useIAM);

            StreamingDataProducer producer = new StreamingDataProducer(bootstrapServers, topic, useIAM);
            
            // Add shutdown hook for graceful cleanup
            Runtime.getRuntime().addShutdownHook(new Thread(producer::close));
            
            producer.startProducing(rate, duration);

        } catch (ParseException e) {
            logger.error("Error parsing command line arguments", e);
            formatter.printHelp("StreamingDataProducer", options);
        } catch (Exception e) {
            logger.error("Error running producer", e);
        }
    }
}
