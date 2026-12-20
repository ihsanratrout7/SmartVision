package smartvision

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object MongoAnalytics {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("SmartVision-Mongo-Analytics")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "3")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    // Read alerts from MongoDB
    val alerts = spark.read
      .format("mongodb")
      .option("connection.uri", "mongodb://localhost:27017")
      .option("database", "smartvision")
      .option("collection", "alerts")
      .load()

    // Prepare timestamp for SQL analysis
    val preparedAlerts = alerts
      .withColumn(
        "event_time",
        to_timestamp(col("event_timestamp"))
      )
      .filter(col("event_time").isNotNull)

    preparedAlerts.createOrReplaceTempView("alerts")

    // Read window aggregation results
    val windows = spark.read
      .format("mongodb")
      .option("connection.uri", "mongodb://localhost:27017")
      .option("database", "smartvision")
      .option("collection", "window_counts")
      .load()

    windows.createOrReplaceTempView("window_counts")

    println("\n========== 1. ALERTS BY OBJECT CLASS ==========")

    spark.sql("""
      SELECT
        object_class,
        COUNT(*) AS alert_count
      FROM alerts
      GROUP BY object_class
      ORDER BY alert_count DESC
    """).show(false)

    println("\n========== 2. ALERTS PER MINUTE ==========")

    spark.sql("""
      SELECT
        date_trunc('minute', event_time) AS minute,
        COUNT(*) AS alert_count
      FROM alerts
      GROUP BY date_trunc('minute', event_time)
      ORDER BY minute
    """).show(false)

    println("\n========== 3. UNIQUE OBJECTS PER REPLAY ==========")

    spark.sql("""
      SELECT
        loop_id,
        COUNT(DISTINCT tracking_id) AS unique_objects,
        COUNT(*) AS total_alerts
      FROM alerts
      GROUP BY loop_id
      ORDER BY loop_id
    """).show(false)

    println("\n========== 4. AVERAGE YOLO CONFIDENCE ==========")

    spark.sql("""
      SELECT
        object_class,
        ROUND(AVG(confidence), 4) AS average_confidence
      FROM alerts
      GROUP BY object_class
      ORDER BY average_confidence DESC
    """).show(false)

    println("\n========== 5. STORED WINDOW COUNTS ==========")

    spark.sql("""
      SELECT
        object_class,
        SUM(count) AS total_window_count,
        COUNT(*) AS number_of_windows
      FROM window_counts
      GROUP BY object_class
    """).show(false)

    spark.stop()
  }
}
