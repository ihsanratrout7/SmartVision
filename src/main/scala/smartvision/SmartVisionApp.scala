package smartvision

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.util.sketch.BloomFilter

object SmartVisionApp {

  // Save documents to MongoDB using deterministic IDs.
  private def saveToMongo(
      df: DataFrame,
      collectionName: String
  ): Unit = {

    df.write
      .format("mongodb")
      .mode("append")
      .option("connection.uri", "mongodb://localhost:27017")
      .option("database", "smartvision")
      .option("collection", collectionName)
      .option("operationType", "replace")
      .option("idFieldList", "_id")
      .option("upsertDocument", "true")
      .save()
  }

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("SmartVision")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "3")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val eventSchema = StructType(Seq(
      StructField("device_id", StringType),
      StructField("clip_id", StringType),
      StructField("loop_id", StringType),
      StructField("tracking_id", IntegerType),
      StructField("object_class", StringType),
      StructField("confidence", DoubleType),
      StructField("frame_id", IntegerType),
      StructField("event_timestamp", StringType),
      StructField("produced_at", StringType)
    ))

    val kafkaDF = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "smartvision-events")
      .option("startingOffsets", "earliest")
      .option("maxOffsetsPerTrigger", "200")
      .option("failOnDataLoss", "false")
      .load()

    val events = kafkaDF
      .select(
        col("value").cast("string").as("json_value")
      )
      .select(
        from_json(col("json_value"), eventSchema).as("event")
      )
      .filter(col("event").isNotNull)
      .select("event.*")
      .withColumn(
        "event_time",
        to_timestamp(col("event_timestamp"))
      )

    // Branch 1: Window aggregation and MongoDB storage
    val windowCounts = events
      .filter(col("event_time").isNotNull)
      .withWatermark("event_time", "2 minutes")
      .groupBy(
        window(col("event_time"), "10 seconds", "5 seconds"),
        col("object_class")
      )
      .count()

    val windowQuery = windowCounts.writeStream
      .outputMode("update")
      .foreachBatch {
        (windowBatchDF: DataFrame, batchId: Long) =>

          val windowDocuments = windowBatchDF
            .select(
              col("window.start").as("window_start"),
              col("window.end").as("window_end"),
              col("object_class"),
              col("count")
            )
            .withColumn(
              "_id",
              concat_ws(
                "|",
                col("window_start").cast("string"),
                col("object_class")
              )
            )
            .withColumn("processed_at", current_timestamp())

          if (windowDocuments.limit(1).count() > 0) {
            saveToMongo(windowDocuments, "window_counts")
          }

          println(
            s"Window batch $batchId saved to MongoDB."
          )
      }
      .option(
        "checkpointLocation",
        "/home/ihsan/SmartVision/checkpoints/window_counts_mongo_v3"
      )
      .trigger(Trigger.ProcessingTime("1 second"))
      .start()

    // Branch 2: Persistent Bloom Filter and alert storage
    val bloom = BloomFilter.create(1000000L, 0.01)

    val bloomQuery = events
      .filter(
        col("device_id").isNotNull &&
        col("clip_id").isNotNull &&
        col("loop_id").isNotNull &&
        col("tracking_id").isNotNull
      )
      .writeStream
      .foreachBatch {
        (batchDF: DataFrame, batchId: Long) =>

          val uniqueRowsDF = batchDF
            .dropDuplicates(Seq(
              "device_id",
              "clip_id",
              "loop_id",
              "tracking_id"
            ))
            .select(
              "device_id",
              "clip_id",
              "loop_id",
              "tracking_id",
              "object_class",
              "confidence",
              "event_timestamp",
              "produced_at"
            )

          val rows = uniqueRowsDF.collect()

          val newAlerts = rows.filter { row =>

            val key =
              s"${row.getAs[String]("device_id")}|" +
              s"${row.getAs[String]("clip_id")}|" +
              s"${row.getAs[String]("loop_id")}|" +
              s"${row.getAs[Int]("tracking_id")}"

            !bloom.mightContainString(key)
          }

          println(s"\nBloom Filter - Batch: $batchId")
          println(s"Unique objects checked: ${rows.length}")
          println(s"New alerts: ${newAlerts.length}")

          newAlerts.foreach { row =>
            println(
              s"ALERT: ${row.getAs[String]("object_class")} " +
              s"(tracking ID: ${row.getAs[Int]("tracking_id")})"
            )
          }

          // Save new alerts before updating Bloom Filter.
          if (newAlerts.nonEmpty) {

            val alertsToSave = spark
              .createDataFrame(
                spark.sparkContext.parallelize(newAlerts.toSeq),
                uniqueRowsDF.schema
              )
              .withColumn(
                "_id",
                concat_ws(
                  "|",
                  col("device_id"),
                  col("clip_id"),
                  col("loop_id"),
                  col("tracking_id").cast("string")
                )
              )
              .withColumn("processed_at", current_timestamp())

            saveToMongo(alertsToSave, "alerts")

            println(
              s"Saved ${newAlerts.length} new alerts to MongoDB."
            )
          }

          // Update Bloom only after successful MongoDB write.
          newAlerts.foreach { row =>

            val key =
              s"${row.getAs[String]("device_id")}|" +
              s"${row.getAs[String]("clip_id")}|" +
              s"${row.getAs[String]("loop_id")}|" +
              s"${row.getAs[Int]("tracking_id")}"

            bloom.putString(key)
          }
      }
      .option(
        "checkpointLocation",
        "/home/ihsan/SmartVision/checkpoints/bloom_alerts_mongo_v3"
      )
      .trigger(Trigger.ProcessingTime("1 second"))
      .start()

    spark.streams.awaitAnyTermination()

    spark.stop()
  }
}
