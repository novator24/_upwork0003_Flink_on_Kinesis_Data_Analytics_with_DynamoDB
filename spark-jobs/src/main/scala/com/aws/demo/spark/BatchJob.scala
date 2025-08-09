package com.aws.demo.spark

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * Batch processing job for historical data analysis and aggregations
 */
object BatchJob {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("AWS Batch Data Processing")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .getOrCreate()

    import spark.implicits._

    val config = parseArgs(args)
    println(s"Starting Batch Job with config: $config")

    try {
      config.jobType match {
        case "daily-aggregation" => runDailyAggregation(spark, config)
        case "user-analytics" => runUserAnalytics(spark, config)
        case "cohort-analysis" => runCohortAnalysis(spark, config)
        case "data-quality" => runDataQualityChecks(spark, config)
        case _ => throw new IllegalArgumentException(s"Unknown job type: ${config.jobType}")
      }
    } catch {
      case e: Exception =>
        println(s"Error in batch job: ${e.getMessage}")
        e.printStackTrace()
        sys.exit(1)
    } finally {
      spark.stop()
    }
  }

  def runDailyAggregation(spark: SparkSession, config: BatchConfig): Unit = {
    import spark.implicits._

    println("Running daily aggregation job...")

    // Read from DynamoDB
    val events = spark.read
      .format("com.audienceproject.spark.dynamodb.datasource")
      .option("tableName", config.sourceTableName)
      .option("region", config.awsRegion)
      .option("filterExpression", s"processing_timestamp >= '${config.startDate}' AND processing_timestamp < '${config.endDate}'")
      .load()

    // Daily aggregations by event type and country
    val dailyAggregations = events
      .withColumn("date", to_date(col("timestamp")))
      .groupBy(col("date"), col("event_type"), col("country"), col("device_type"))
      .agg(
        count("*").as("total_events"),
        countDistinct("user_id").as("unique_users"),
        countDistinct("session_id").as("unique_sessions"),
        sum(when(col("event_type") === "purchase", 
          col("properties.amount").cast("double")).otherwise(0)).as("total_revenue"),
        avg(when(col("event_type") === "purchase", 
          col("properties.amount").cast("double")).otherwise(null)).as("avg_order_value"),
        approx_count_distinct("ip_address").as("unique_ips")
      )
      .withColumn("partition_key", concat(lit("daily_"), col("date"), lit("_"), col("event_type")))
      .withColumn("sort_key", concat(col("country"), lit("_"), col("device_type")))
      .withColumn("aggregation_date", current_date())
      .withColumn("ttl", unix_timestamp() + 86400 * 90) // 90 days retention

    // Write to DynamoDB aggregations table
    dailyAggregations.write
      .format("com.audienceproject.spark.dynamodb.datasource")
      .option("tableName", config.targetTableName)
      .option("region", config.awsRegion)
      .mode("overwrite")
      .save()

    // Also save to S3 for data lake
    dailyAggregations.write
      .mode("overwrite")
      .partitionBy("date", "event_type")
      .parquet(s"${config.s3OutputPath}/daily-aggregations/year=${config.startDate.take(4)}/month=${config.startDate.substring(5,7)}")

    println(s"Daily aggregation completed. Processed ${dailyAggregations.count()} aggregated records.")
  }

  def runUserAnalytics(spark: SparkSession, config: BatchConfig): Unit = {
    import spark.implicits._

    println("Running user analytics job...")

    val events = spark.read
      .format("com.audienceproject.spark.dynamodb.datasource")
      .option("tableName", config.sourceTableName)
      .option("region", config.awsRegion)
      .load()

    // User behavior analytics
    val userMetrics = events
      .groupBy("user_id")
      .agg(
        count("*").as("total_events"),
        countDistinct("session_id").as("total_sessions"),
        countDistinct("event_type").as("unique_event_types"),
        sum(when(col("event_type") === "purchase", 1).otherwise(0)).as("total_purchases"),
        sum(when(col("event_type") === "purchase", 
          col("properties.amount").cast("double")).otherwise(0)).as("lifetime_value"),
        min("timestamp").as("first_seen"),
        max("timestamp").as("last_seen"),
        collect_set("country").as("countries_visited"),
        collect_set("device_type").as("device_types_used")
      )
      .withColumn("days_active", datediff(col("last_seen"), col("first_seen")) + 1)
      .withColumn("avg_session_length", col("total_events") / col("total_sessions"))
      .withColumn("customer_segment", 
        when(col("lifetime_value") > 1000, "high_value")
        .when(col("lifetime_value") > 100, "medium_value")
        .otherwise("low_value"))
      .withColumn("partition_key", col("user_id"))
      .withColumn("sort_key", lit("profile"))
      .withColumn("analysis_date", current_date())
      .withColumn("ttl", unix_timestamp() + 86400 * 365) // 1 year retention

    // Write user analytics to DynamoDB
    userMetrics.write
      .format("com.audienceproject.spark.dynamodb.datasource")
      .option("tableName", s"${config.targetTableName}-user-analytics")
      .option("region", config.awsRegion)
      .mode("overwrite")
      .save()

    println(s"User analytics completed. Analyzed ${userMetrics.count()} users.")
  }

  def runCohortAnalysis(spark: SparkSession, config: BatchConfig): Unit = {
    import spark.implicits._

    println("Running cohort analysis...")

    val events = spark.read
      .format("com.audienceproject.spark.dynamodb.datasource")
      .option("tableName", config.sourceTableName)
      .option("region", config.awsRegion)
      .load()

    // User first activity (cohort assignment)
    val userCohorts = events
      .groupBy("user_id")
      .agg(min("timestamp").as("first_activity"))
      .withColumn("cohort_month", date_format(col("first_activity"), "yyyy-MM"))

    // Monthly user activity
    val monthlyActivity = events
      .withColumn("activity_month", date_format(col("timestamp"), "yyyy-MM"))
      .groupBy("user_id", "activity_month")
      .agg(count("*").as("monthly_events"))

    // Cohort retention analysis
    val cohortRetention = userCohorts
      .join(monthlyActivity, "user_id")
      .withColumn("months_since_first", 
        months_between(to_date(col("activity_month"), "yyyy-MM"), 
                      to_date(col("cohort_month"), "yyyy-MM")))
      .groupBy("cohort_month", "months_since_first")
      .agg(
        countDistinct("user_id").as("active_users"),
        sum("monthly_events").as("total_events")
      )

    // Calculate retention rates
    val cohortSizes = userCohorts
      .groupBy("cohort_month")
      .agg(countDistinct("user_id").as("cohort_size"))

    val retentionRates = cohortRetention
      .join(cohortSizes, "cohort_month")
      .withColumn("retention_rate", col("active_users") / col("cohort_size"))
      .withColumn("partition_key", concat(lit("cohort_"), col("cohort_month")))
      .withColumn("sort_key", concat(lit("month_"), col("months_since_first")))
      .withColumn("analysis_date", current_date())
      .withColumn("ttl", unix_timestamp() + 86400 * 365) // 1 year retention

    // Write cohort analysis to DynamoDB
    retentionRates.write
      .format("com.audienceproject.spark.dynamodb.datasource")
      .option("tableName", s"${config.targetTableName}-cohort-analysis")
      .option("region", config.awsRegion)
      .mode("overwrite")
      .save()

    println(s"Cohort analysis completed. Analyzed ${retentionRates.count()} cohort periods.")
  }

  def runDataQualityChecks(spark: SparkSession, config: BatchConfig): Unit = {
    import spark.implicits._

    println("Running data quality checks...")

    val events = spark.read
      .format("com.audienceproject.spark.dynamodb.datasource")
      .option("tableName", config.sourceTableName)
      .option("region", config.awsRegion)
      .load()

    val totalRecords = events.count()

    // Data quality metrics
    val qualityMetrics = Seq(
      ("total_records", totalRecords),
      ("null_user_ids", events.filter(col("user_id").isNull).count()),
      ("null_event_types", events.filter(col("event_type").isNull).count()),
      ("null_timestamps", events.filter(col("timestamp").isNull).count()),
      ("duplicate_event_ids", events.groupBy("event_id").count().filter(col("count") > 1).count()),
      ("future_timestamps", events.filter(col("timestamp") > current_timestamp()).count()),
      ("invalid_countries", events.filter(length(col("country")) != 2).count()),
      ("missing_properties", events.filter(col("properties").isNull).count())
    ).toDF("metric_name", "metric_value")

    // Calculate data quality score
    val qualityScore = qualityMetrics
      .withColumn("quality_score", 
        when(col("metric_name") === "total_records", 100.0)
        .otherwise(100.0 - (col("metric_value") * 100.0 / totalRecords)))

    // Create quality report
    val qualityReport = qualityScore
      .withColumn("partition_key", lit("data_quality"))
      .withColumn("sort_key", concat(lit("metric_"), col("metric_name")))
      .withColumn("check_date", current_date())
      .withColumn("total_records", lit(totalRecords))
      .withColumn("ttl", unix_timestamp() + 86400 * 30) // 30 days retention

    // Write quality report to DynamoDB
    qualityReport.write
      .format("com.audienceproject.spark.dynamodb.datasource")
      .option("tableName", s"${config.targetTableName}-quality-reports")
      .option("region", config.awsRegion)
      .mode("overwrite")
      .save()

    // Print quality summary
    println("Data Quality Summary:")
    qualityScore.show()

    val averageQualityScore = qualityScore
      .filter(col("metric_name") =!= "total_records")
      .agg(avg("quality_score"))
      .collect()(0)(0).asInstanceOf[Double]

    println(f"Overall Data Quality Score: $averageQualityScore%.2f%%")
  }

  case class BatchConfig(
    sourceTableName: String = "demo-streaming-results",
    targetTableName: String = "demo-aggregations",
    awsRegion: String = "us-east-1",
    s3OutputPath: String = "s3://demo-data-lake",
    startDate: String = "2023-01-01",
    endDate: String = "2023-01-02",
    jobType: String = "daily-aggregation"
  )

  def parseArgs(args: Array[String]): BatchConfig = {
    var config = BatchConfig()
    
    val argsMap = args.sliding(2, 1).collect {
      case Array("--source-table", value) => "sourceTableName" -> value
      case Array("--target-table", value) => "targetTableName" -> value
      case Array("--aws-region", value) => "awsRegion" -> value
      case Array("--s3-output", value) => "s3OutputPath" -> value
      case Array("--start-date", value) => "startDate" -> value
      case Array("--end-date", value) => "endDate" -> value
      case Array("--job-type", value) => "jobType" -> value
    }.toMap

    config = config.copy(
      sourceTableName = argsMap.getOrElse("sourceTableName", config.sourceTableName),
      targetTableName = argsMap.getOrElse("targetTableName", config.targetTableName),
      awsRegion = argsMap.getOrElse("awsRegion", config.awsRegion),
      s3OutputPath = argsMap.getOrElse("s3OutputPath", config.s3OutputPath),
      startDate = argsMap.getOrElse("startDate", config.startDate),
      endDate = argsMap.getOrElse("endDate", config.endDate),
      jobType = argsMap.getOrElse("jobType", config.jobType)
    )

    config
  }
}
