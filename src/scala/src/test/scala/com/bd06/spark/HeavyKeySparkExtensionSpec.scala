package com.bd06.spark

import org.apache.spark.sql.{SparkSession, functions => F}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class HeavyKeySparkExtensionSpec extends AnyFunSuite with BeforeAndAfterAll {

  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    HeavyKeySketchExtension.resetObservedOperators()
    spark = SparkSession
      .builder()
      .appName("BD06-Scala-Extension-Test")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.extensions", "com.bd06.spark.HeavyKeySketchExtension")
      .config("spark.bd06.sketch.enabled", "true")
      .config("spark.bd06.cms.width", "2048")
      .config("spark.bd06.cms.depth", "5")
      .config("spark.bd06.hll.precision", "12")
      .config("spark.bd06.reservoir.size", "512")
      .config("spark.bd06.threshold.alpha", "5.0")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = {
    if (spark != null) spark.stop()
  }

  test("Spark SQL extension loads Catalyst rule and profiles skewed column") {
    val s = spark
    import s.implicits._

    val data = Seq.fill(4000)("hot_key_0") ++
      (1 to 200).flatMap(i => Seq.fill(15)(s"cold_key_$i"))
    val df = data.toDF("k").repartition(4).cache()
    assert(df.count() == 7000L)

    // Profile using executor-side merged sketches
    val profile = HeavyKeySketchProfiler.profileColumn(df, "k")
    val predictedKeys = profile.predictions.map(_.key).toSet
    assert(profile.totalCount == 7000L)
    assert(predictedKeys.contains("hot_key_0"), s"Expected hot_key_0 in $predictedKeys")

    // Execute salted Spark SQL aggregation using predicted keys and verify exact equivalence
    val hotBroadcast = predictedKeys.toSeq
    val salted = df
      .withColumn("_rid", F.monotonically_increasing_id())
      .withColumn(
        "salted_k",
        F.when(F.col("k").isin(hotBroadcast: _*), F.concat(F.col("k"), F.lit("__salt_"), F.pmod(F.col("_rid"), F.lit(4))))
          .otherwise(F.col("k"))
      )

    val baselineCounts = df.groupBy("k").count().collect().map(r => r.getString(0) -> r.getLong(1)).toMap
    val saltedCounts = salted
      .groupBy("k", "salted_k")
      .count()
      .groupBy("k")
      .agg(F.sum("count").alias("count"))
      .collect()
      .map(r => r.getString(0) -> r.getLong(1))
      .toMap

    assert(baselineCounts == saltedCounts)
    assert(HeavyKeySketchExtension.getObservedOperators > 0L, "Catalyst optimizer rule was not invoked")
  }
}

