package com.bd06.spark

import com.bd06.sketches._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Literal, Murmur3Hash}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Join, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.types.DataTypes

import java.util.concurrent.atomic.AtomicLong

/** Configuration bundle for the BD-06 Spark SQL Sketch Extension. */
final case class SketchExtensionConfig(
    enabled: Boolean = true,
    cmsWidth: Int = 4096,
    cmsDepth: Int = 5,
    hllPrecision: Int = 12,
    reservoirSize: Int = 1024,
    thresholdAlpha: Double = 5.0,
    seed: Int = 42
)

object SketchExtensionConfig {
  def fromSpark(spark: SparkSession): SketchExtensionConfig = {
    val conf = spark.conf
    SketchExtensionConfig(
      enabled = conf.get("spark.bd06.sketch.enabled", "true").toBoolean,
      cmsWidth = conf.get("spark.bd06.cms.width", "4096").toInt,
      cmsDepth = conf.get("spark.bd06.cms.depth", "5").toInt,
      hllPrecision = conf.get("spark.bd06.hll.precision", "12").toInt,
      reservoirSize = conf.get("spark.bd06.reservoir.size", "1024").toInt,
      thresholdAlpha = conf.get("spark.bd06.threshold.alpha", "5.0").toDouble,
      seed = conf.get("spark.bd06.seed", "42").toInt
    )
  }
}

/** Catalyst Observer Rule registered by HeavyKeySketchExtension.
  *
  * NOTE: This rule is observer-only — it counts analyzed shuffle-producing
  * operators (Aggregate, Join) and returns the logical plan unmodified.
  * It does NOT automatically rewrite queries or inject salting.
  */
class HeavyKeyOptimizerRule(spark: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    val cfg = SketchExtensionConfig.fromSpark(spark)
    if (cfg.enabled) {
      plan.foreach {
        case _: Aggregate => HeavyKeySketchExtension.incrementObservedOperators()
        case _: Join      => HeavyKeySketchExtension.incrementObservedOperators()
        case _            =>
      }
    }
    plan
  }
}

/** Spark SQL Extension entrypoint (`spark.sql.extensions=com.bd06.spark.HeavyKeySketchExtension`).
  *
  * Registers:
  *   1. A Catalyst Optimizer Rule (`HeavyKeyOptimizerRule`)
  *   2. A Spark SQL scalar UDF (`bd06_salt_key(key, isHeavy, saltFactor, rowId)`)
  */
class HeavyKeySketchExtension extends (org.apache.spark.sql.SparkSessionExtensions => Unit) {
  override def apply(extensions: org.apache.spark.sql.SparkSessionExtensions): Unit = {
    extensions.injectOptimizerRule(spark => new HeavyKeyOptimizerRule(spark))
    extensions.injectFunction(
      (
        org.apache.spark.sql.catalyst.FunctionIdentifier("bd06_salt_key"),
        new org.apache.spark.sql.catalyst.expressions.ExpressionInfo(
          classOf[HeavyKeySketchExtension].getName,
          "bd06_salt_key"
        ),
        (children: Seq[org.apache.spark.sql.catalyst.expressions.Expression]) => {
          require(children.size == 4, "bd06_salt_key requires (key, isHeavy, saltFactor, rowId)")
          // Placeholder expression: computes Murmur3Hash over arguments rather than actual key salting.
          // Actual per-key salting in Spark benchmarks is performed via DataFrame SQL expressions
          // in `src/python/salting/adaptive_salting.py` (`build_adaptive_salted_df`).
          Murmur3Hash(children, 42)
        }
      )
    )
  }
}

object HeavyKeySketchExtension {
  private val observedOps = new AtomicLong(0L)

  def incrementObservedOperators(): Long = observedOps.incrementAndGet()
  def getObservedOperators: Long = observedOps.get()
  def resetObservedOperators(): Unit = observedOps.set(0L)
}

/** Executor-side distributed sketch profiler for Spark DataFrames.
  *
  * Scans a key column inside Spark partitions (`mapPartitions`), builds
  * partition-local CMS + HLL + Reservoir sketches, merges them via `reduce`,
  * and returns heavy-key predictions with confidence scores.
  */
object HeavyKeySketchProfiler {

  final case class ProfileResult(
      predictions: Seq[HeavyKeyPrediction],
      threshold: Double,
      estimatedCardinality: Double,
      totalCount: Long,
      sketchMemoryBytes: Long,
      sketchScanNanos: Long
  )

  def profileColumn(df: DataFrame, keyCol: String): ProfileResult = {
    val spark = df.sparkSession
    val cfg = SketchExtensionConfig.fromSpark(spark)
    val startNs = System.nanoTime()

    val mergedOpt = df
      .select(org.apache.spark.sql.functions.col(keyCol).cast(DataTypes.StringType))
      .rdd
      .mapPartitionsWithIndex { (partIdx, iter) =>
        val cms = new CountMinSketch(cfg.cmsWidth, cfg.cmsDepth, cfg.seed)
        val hll = new HyperLogLog(cfg.hllPrecision, cfg.seed)
        val res = new ReservoirSampler(cfg.reservoirSize, cfg.seed + partIdx)
        while (iter.hasNext) {
          val row = iter.next()
          if (!row.isNullAt(0)) {
            val k = row.getString(0)
            val h = scala.util.hashing.MurmurHash3.stringHash(k, cfg.seed)
            cms.updateHash(h)
            hll.addHash(h ^ 0x9e3779b9)
            res.add(k)
          }
        }
        Iterator.single((cms, hll, res))
      }
      .reduce { case ((c1, h1, r1), (c2, h2, r2)) =>
        (c1.mergeInPlace(c2), h1.mergeInPlace(h2), r1.mergeInPlace(r2))
      }

    val elapsedNs = System.nanoTime() - startNs
    val (cms, hll, res) = mergedOpt
    val predictor = new HeavyKeyPredictor(cms, hll, res, cfg.thresholdAlpha)
    val preds = predictor.predict()

    ProfileResult(
      predictions = preds,
      threshold = predictor.getThreshold,
      estimatedCardinality = hll.estimateCardinality(),
      totalCount = cms.totalCount,
      sketchMemoryBytes = cms.memoryBytes + hll.memoryBytes + res.memoryBytes,
      sketchScanNanos = elapsedNs
    )
  }
}

