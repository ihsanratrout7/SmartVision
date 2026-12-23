package smartvision

import org.apache.spark.sql.SparkSession
import org.apache.spark.util.sketch.BloomFilter
import scala.collection.mutable
import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets

object BloomEvaluation {
  def main(args: Array[String]): Unit = {
    val input = if (args.length > 0) args(0) else "../data/processed/events_pie.jsonl"
    val output = if (args.length > 1) args(1) else "results/bloom_evaluation.txt"
    val expectedItems = 1000000L
    val targetFpp = 0.01
    val negativeQueries = 100000

    val spark = SparkSession.builder()
      .appName("SmartVision Bloom Evaluation")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "3")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    try {
      val rows = spark.read.json(input)
        .select("device_id", "clip_id", "tracking_id", "frame_id")
        .orderBy("frame_id", "tracking_id")
        .collect()

      val keys = rows.map { row =>
        s"${row.getAs[String]("device_id")}|" +
        s"${row.getAs[String]("clip_id")}|" +
        s"${row.getAs[Any]("tracking_id").toString}"
      }

      // Exact stream-style membership + insertion pass.
      val exactSet = mutable.HashSet.empty[String]
      var exactNew = 0
      val exactStart = System.nanoTime()
      keys.foreach { key =>
        if (!exactSet.contains(key)) {
          exactSet.add(key)
          exactNew += 1
        }
      }
      val exactTimeMs = (System.nanoTime() - exactStart) / 1e6

      // Bloom stream-style membership + insertion pass, independent of exactSet.
      val bloom = BloomFilter.create(expectedItems, targetFpp)
      var bloomNew = 0
      val bloomStart = System.nanoTime()
      keys.foreach { key =>
        if (!bloom.mightContainString(key)) {
          bloom.putString(key)
          bloomNew += 1
        }
      }
      val bloomTimeMs = (System.nanoTime() - bloomStart) / 1e6

      // Query guaranteed non-members after inserting all actual unique keys.
      // The reserved prefix is not used by the dataset key format.
      var falsePositives = 0
      val negativeStart = System.nanoTime()
      var i = 0
      while (i < negativeQueries) {
        val negativeKey = s"__SMARTVISION_NON_MEMBER_TEST__|$i"
        if (bloom.mightContainString(negativeKey)) falsePositives += 1
        i += 1
      }
      val negativeQueryTimeMs = (System.nanoTime() - negativeStart) / 1e6
      val measuredFpp = falsePositives.toDouble / negativeQueries

      val bits = (-expectedItems * math.log(targetFpp) /
        (math.log(2) * math.log(2))).toLong
      val mib = bits / 8.0 / 1024.0 / 1024.0

      val report = s"""
SMARTVISION - BLOOM FILTER EVALUATION
Input file: $input

Dataset:
Total events: ${keys.length}
Exact unique keys: ${exactSet.size}
Repeated events: ${keys.length - exactSet.size}

Stream-style duplicate screening (same ordered input):
Exact HashSet new keys: $exactNew
Exact HashSet execution time (ms): $exactTimeMs
Bloom-reported new keys: $bloomNew
Bloom execution time (ms): $bloomTimeMs
Unique-key difference (Bloom minus exact): ${bloomNew - exactNew}

False-positive experiment (independent negative queries):
Bloom capacity: $expectedItems
Target false positive probability: $targetFpp
Negative queries tested: $negativeQueries
False positives: $falsePositives
Measured false positive rate: ${measuredFpp * 100.0}%
Negative-query test time (ms): $negativeQueryTimeMs

Theoretical Bloom bit-array:
Estimated bits: $bits
Estimated size (MiB): $mib

Method and interpretation:
- Exact and Bloom screening process the same ordered event keys.
- Both timed passes perform membership checks and insert only keys classified as new.
- Bloom false positives can cause a genuinely new key to be treated as already seen.
- The independent false-positive experiment queries $negativeQueries synthetic keys with a reserved prefix after inserting the dataset keys.
- The measured false-positive rate is workload/configuration-specific; it is an estimate from this finite test, not a guarantee.
- Bloom size is theoretical bit-array size, not measured JVM heap usage; HashSet heap usage was not measured.
- The evaluation is offline and separate from Spark Structured Streaming.
- Key = device_id|clip_id|tracking_id.
"""
      val outPath = Paths.get(output)
      if (outPath.getParent != null) Files.createDirectories(outPath.getParent)
      Files.write(outPath, report.getBytes(StandardCharsets.UTF_8))
      println(report)
      println(s"Results saved to: $output")
    } finally {
      spark.stop()
    }
  }
}
