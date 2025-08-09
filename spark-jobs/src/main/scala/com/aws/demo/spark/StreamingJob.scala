package com.aws.demo.spark

import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{OutputMode, Trigger}
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}

import java.util.concurrent.TimeUnit

/**
 * Main Spark Streaming job for processing Kafka events and writing to DynamoDB
 */
object StreamingJob {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("AWS Streaming Data Processing")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.sql.streaming.metricsEnabled", "true")
      .getOrCreate()

    import spark.implicits._

    // Parse command line arguments
    val config = parseArgs(args)
    
    println(s"Starting Spark Streaming Job with config: $config")

    try {
      // Read from Kafka
      val kafkaStream = readFromKafka(spark, config)
      
      // Process the stream
      val processedStream = processEvents(kafkaStream)
      
      // Write to DynamoDB
      val query = writeToDynamoDB(processedStream, config)
      
      // Wait for termination
      query.awaitTermination()
      
    } catch {
      case e: Exception =>
        println(s"Error in streaming job: ${e.getMessage}")
        e.printStackTrace()
    } finally {
      spark.stop()
    }
  }

  def readFromKafka(spark: SparkSession, config: JobConfig): DataFrame = {
    val kafkaOptions = Map(
      "kafka.bootstrap.servers" -> config.kafkaBootstrapServers,
      "subscribe" -> config.kafkaTopic,
      "startingOffsets" -> "latest",
      "failOnDataLoss" -> "false",
      "kafka.security.protocol" -> "SASL_SSL",
      "kafka.sasl.mechanism" -> "AWS_MSK_IAM",
      "kafka.sasl.jaas.config" -> "software.amazon.msk.auth.iam.IAMLoginModule required;",
      "kafka.sasl.client.callback.handler.class" -> "software.amazon.msk.auth.iam.IAMClientCallbackHandler"
    )

    spark.readStream
      .format("kafka")
      .options(kafkaOptions)
      .load()
  }

  def processEvents(kafkaStream: DataFrame): DataFrame = {
    import kafkaStream.sparkSession.implicits._

    // Define the schema for the streaming events
    val eventSchema = StructType(Array(
      StructField("event_id", StringType, nullable = false),
      StructField("user_id", StringType, nullable = false),
      StructField("session_id", StringType, nullable = false),
      StructField("event_type", StringType, nullable = false),
      StructField("timestamp", TimestampType, nullable = false),
      StructField("ip_address", StringType, nullable = true),
      StructField("user_agent", StringType, nullable = true),
      StructField("country", StringType, nullable = true),
      StructField("device_type", StringType, nullable = true),
      StructField("properties", MapType(StringType, StringType), nullable = true)
    ))

    // Parse JSON events from Kafka
    val parsedEvents = kafkaStream
      .select(
        col("key").cast("string").as("partition_key"),
        from_json(col("value").cast("string"), eventSchema).as("event"),
        col("timestamp").as("kafka_timestamp"),
        col("partition"),
        col("offset")
      )
      .select(
        col("partition_key"),
        col("event.*"),
        col("kafka_timestamp"),
        col("partition"),
        col("offset")
      )

    // Add processing timestamp and derived fields
    val enrichedEvents = parsedEvents
      .withColumn("processing_timestamp", current_timestamp())
      .withColumn("year", year(col("timestamp")))
      .withColumn("month", month(col("timestamp")))
      .withColumn("day", dayofmonth(col("timestamp")))
      .withColumn("hour", hour(col("timestamp")))
      .withColumn("sort_key", concat(col("timestamp"), lit("_"), col("event_id")))
      .withColumn("ttl", unix_timestamp() + 86400 * 30) // 30 days TTL

    // Perform windowed aggregations
    val windowedMetrics = enrichedEvents
      .withWatermark("timestamp", "1 minute")
      .groupBy(
        window(col("timestamp"), "5 minutes"),
        col("event_type"),
        col("country"),
        col("device_type")
      )
      .agg(
        count("*").as("event_count"),
        countDistinct("user_id").as("unique_users"),
        countDistinct("session_id").as("unique_sessions"),
        avg(when(col("event_type") === "purchase", 
          col("properties.amount").cast("double")).otherwise(null)).as("avg_purchase_amount"),
        sum(when(col("event_type") === "purchase", 
          col("properties.amount").cast("double")).otherwise(0)).as("total_revenue")
      )
      .select(
        concat(lit("metrics_"), col("event_type"), lit("_"), 
               col("country"), lit("_"), col("device_type")).as("partition_key"),
        concat(col("window.start"), lit("_"), col("window.end")).as("sort_key"),
        col("window.start").as("window_start"),
        col("window.end").as("window_end"),
        col("event_type"),
        col("country"),
        col("device_type"),
        col("event_count"),
        col("unique_users"),
        col("unique_sessions"),
        col("avg_purchase_amount"),
        col("total_revenue"),
        current_timestamp().as("processing_timestamp"),
        (unix_timestamp() + 86400 * 7).as("ttl") // 7 days TTL for metrics
      )

    enrichedEvents
  }

  def writeToDynamoDB(processedStream: DataFrame, config: JobConfig) = {
    processedStream.writeStream
      .format("com.audienceproject.spark.dynamodb.datasource")
      .option("tableName", config.dynamoTableName)
      .option("region", config.awsRegion)
      .option("checkpointLocation", config.checkpointLocation)
      .outputMode(OutputMode.Append())
      .trigger(Trigger.ProcessingTime(30, TimeUnit.SECONDS))
      .option("cleanSource", "delete")
      .start()
  }

  // Session aggregation job for user behavior analysis
  def sessionAggregationJob(spark: SparkSession, config: JobConfig): Unit = {
    import spark.implicits._

    val kafkaStream = readFromKafka(spark, config)
    
    val sessionMetrics = kafkaStream
      .select(from_json(col("value").cast("string"), getEventSchema()).as("event"))
      .select("event.*")
      .withWatermark("timestamp", "30 minutes")
      .groupBy(
        window(col("timestamp"), "10 minutes"),
        col("user_id"),
        col("session_id")
      )
      .agg(
        count("*").as("total_events"),
        countDistinct("event_type").as("unique_event_types"),
        min("timestamp").as("session_start"),
        max("timestamp").as("session_end"),
        collect_list("event_type").as("event_sequence"),
        sum(when(col("event_type") === "purchase", 
          col("properties.amount").cast("double")).otherwise(0)).as("session_revenue")
      )
      .select(
        col("user_id").as("partition_key"),
        concat(col("session_id"), lit("_"), col("session_start")).as("sort_key"),
        col("user_id"),
        col("session_id"),
        col("session_start"),
        col("session_end"),
        col("total_events"),
        col("unique_event_types"),
        col("event_sequence"),
        col("session_revenue"),
        current_timestamp().as("processing_timestamp"),
        (unix_timestamp() + 86400 * 30).as("ttl")
      )

    sessionMetrics.writeStream
      .format("com.audienceproject.spark.dynamodb.datasource")
      .option("tableName", s"${config.dynamoTableName}-sessions")
      .option("region", config.awsRegion)
      .option("checkpointLocation", s"${config.checkpointLocation}/sessions")
      .outputMode(OutputMode.Append())
      .trigger(Trigger.ProcessingTime(1, TimeUnit.MINUTES))
      .start()
      .awaitTermination()
  }

  def getEventSchema(): StructType = {
    StructType(Array(
      StructField("event_id", StringType, nullable = false),
      StructField("user_id", StringType, nullable = false),
      StructField("session_id", StringType, nullable = false),
      StructField("event_type", StringType, nullable = false),
      StructField("timestamp", TimestampType, nullable = false),
      StructField("ip_address", StringType, nullable = true),
      StructField("user_agent", StringType, nullable = true),
      StructField("country", StringType, nullable = true),
      StructField("device_type", StringType, nullable = true),
      StructField("properties", MapType(StringType, StringType), nullable = true)
    ))
  }

  case class JobConfig(
    kafkaBootstrapServers: String = "localhost:9092",
    kafkaTopic: String = "streaming-events",
    dynamoTableName: String = "demo-streaming-results",
    awsRegion: String = "us-east-1",
    checkpointLocation: String = "/tmp/spark-checkpoints",
    jobType: String = "streaming"
  )

  def parseArgs(args: Array[String]): JobConfig = {
    var config = JobConfig()
    
    val argsMap = args.sliding(2, 1).collect {
      case Array("--kafka-bootstrap-servers", value) => "kafkaBootstrapServers" -> value
      case Array("--kafka-topic", value) => "kafkaTopic" -> value
      case Array("--dynamo-table", value) => "dynamoTableName" -> value
      case Array("--aws-region", value) => "awsRegion" -> value
      case Array("--checkpoint-location", value) => "checkpointLocation" -> value
      case Array("--job-type", value) => "jobType" -> value
    }.toMap

    config = config.copy(
      kafkaBootstrapServers = argsMap.getOrElse("kafkaBootstrapServers", config.kafkaBootstrapServers),
      kafkaTopic = argsMap.getOrElse("kafkaTopic", config.kafkaTopic),
      dynamoTableName = argsMap.getOrElse("dynamoTableName", config.dynamoTableName),
      awsRegion = argsMap.getOrElse("awsRegion", config.awsRegion),
      checkpointLocation = argsMap.getOrElse("checkpointLocation", config.checkpointLocation),
      jobType = argsMap.getOrElse("jobType", config.jobType)
    )

    config
  }
}
