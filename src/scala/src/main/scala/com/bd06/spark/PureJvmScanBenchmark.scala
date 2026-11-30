package com.bd06.spark

import com.bd06.sketches._
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.DataTypes

/** Pure-JVM scan-overhead benchmark for BD-06 sketches.
  *
  * Compares a pure-Scala baseline partition scan (reading every key string
  * and counting rows) against the same partition scan with CMS + HLL +
  * Reservoir updates, both timed inside the JVM via System.nanoTime() with
  * zero Py4J overhead in the timed region.
  */
object PureJvmScanBenchmark {

  final case class JvmScanResult(
      skew: Double,
      numRecords: Long,
      baselineNanos: Long,
      sketchNanos: Long,
      overheadPct: Double,
      predictedHeavyCount: Int,
      estimatedCardinality: Double
  )

  def runTrial(df: DataFrame, keyCol: String, skew: Double): JvmScanResult = {
    val spark = df.sparkSession
    val cfg = SketchExtensionConfig.fromSpark(spark)
    val rdd = df.select(org.apache.spark.sql.functions.col(keyCol).cast(DataTypes.StringType)).rdd

    // Force caching in memory so disk/generator I/O doesn't dominate either path,
    // OR materialize into an Array[String] per partition? No, rdd.cache() + count()
    // ensures both baseline and sketch scan identical in-memory Spark partitions.
    val cached = rdd.cache()
    val totalRows = cached.count()

    // 1. Pure-JVM baseline scan: iterate every row and extract string key
    val t0 = System.nanoTime()
    val baseCount = cached
      .mapPartitions { iter =>
        var cnt = 0L
        var lenSum = 0L
        while (iter.hasNext) {
          val row = iter.next()
          if (!row.isNullAt(0)) {
            val k = row.getString(0)
            lenSum += k.length
            cnt += 1L
          }
        }
        Iterator.single((cnt, lenSum))
      }
      .reduce { case ((c1, l1), (c2, l2)) => (c1 + c2, l1 + l2) }
    val baselineNs = System.nanoTime() - t0

    // 2. Pure-JVM sketch scan: identical iteration + CMS + HLL + Reservoir + merge
    val t1 = System.nanoTime()
    val (cms, hll, res) = cached
      .mapPartitionsWithIndex { (partIdx, iter) =>
        val cmsLocal = new CountMinSketch(cfg.cmsWidth, cfg.cmsDepth, cfg.seed)
        val hllLocal = new HyperLogLog(cfg.hllPrecision, cfg.seed)
        val resLocal = new ReservoirSampler(cfg.reservoirSize, cfg.seed + partIdx)
        while (iter.hasNext) {
          val row = iter.next()
          if (!row.isNullAt(0)) {
            val k = row.getString(0)
            cmsLocal.update(k)
            hllLocal.add(k)
            resLocal.add(k)
          }
        }
        Iterator.single((cmsLocal, hllLocal, resLocal))
      }
      .reduce { case ((c1, h1, r1), (c2, h2, r2)) =>
        (c1.mergeInPlace(c2), h1.mergeInPlace(h2), r1.mergeInPlace(r2))
      }
    val sketchNs = System.nanoTime() - t1

    val predictor = new HeavyKeyPredictor(cms, hll, res, cfg.thresholdAlpha)
    val preds = predictor.predict()

    cached.unpersist(blocking = false)

    val overhead = if (baselineNs > 0L) {
      (sketchNs - baselineNs).toDouble / baselineNs.toDouble * 100.0
    } else 0.0

    // Prevent dead-code elimination
    require(baseCount._1 >= 0L)

    JvmScanResult(
      skew = skew,
      numRecords = totalRows,
      baselineNanos = baselineNs,
      sketchNanos = sketchNs,
      overheadPct = overhead,
      predictedHeavyCount = preds.size,
      estimatedCardinality = hll.estimateCardinality()
    )
  }
}
