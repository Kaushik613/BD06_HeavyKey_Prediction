package com.bd06.spark

import com.bd06.sketches._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.types.DataTypes
import scala.util.hashing.MurmurHash3

/** Pure-JVM scan-overhead benchmark for BD-06 sketches.
  *
  * Compares a pure-Scala baseline partition scan against the same partition
  * scan with fused single-hash CMS + HLL + Algorithm-L Reservoir updates,
  * both timed inside the JVM via System.nanoTime() with zero Py4J overhead.
  *
  * Supports:
  *   - In-memory cached RDD scan (stride = 1 full stream, or strided sampling)
  *   - Realistic Parquet FileScan stage (reading Parquet rows from disk)
  */
object PureJvmScanBenchmark {

  final case class JvmScanResult(
      mode: String,
      skew: Double,
      stride: Int,
      numRecords: Long,
      baselineNanos: Long,
      sketchNanos: Long,
      overheadPct: Double,
      predictedHeavyCount: Int,
      estimatedCardinality: Double,
      sketchMemoryBytes: Long
  )

  def runTrial(df: DataFrame, keyCol: String, skew: Double, stride: Int = 1): JvmScanResult = {
    val spark = df.sparkSession
    val cfg = SketchExtensionConfig.fromSpark(spark)
    val cached = df.select(org.apache.spark.sql.functions.col(keyCol).cast(DataTypes.StringType)).rdd.cache()
    val totalRows = cached.count()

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

    val t1 = System.nanoTime()
    val (cms, hll, res) = cached
      .mapPartitionsWithIndex { (partIdx, iter) =>
        val cmsLocal = new CountMinSketch(cfg.cmsWidth, cfg.cmsDepth, cfg.seed)
        val hllLocal = new HyperLogLog(cfg.hllPrecision, cfg.seed)
        val resLocal = new ReservoirSampler(cfg.reservoirSize, cfg.seed + partIdx)
        var idx = 0L
        while (iter.hasNext) {
          val row = iter.next()
          if (!row.isNullAt(0)) {
            val k = row.getString(0)
            if (stride <= 1 || (idx % stride == 0L)) {
              val h = MurmurHash3.stringHash(k, cfg.seed)
              cmsLocal.updateHash(h, stride.toLong)
              hllLocal.addHash(h ^ 0x9e3779b9)
              resLocal.add(k)
            }
            idx += 1L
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
    require(baseCount._1 >= 0L)

    val overhead = if (baselineNs > 0L) (sketchNs - baselineNs).toDouble / baselineNs.toDouble * 100.0 else 0.0
    JvmScanResult(
      mode = "cached_rdd",
      skew = skew,
      stride = stride,
      numRecords = totalRows,
      baselineNanos = baselineNs,
      sketchNanos = sketchNs,
      overheadPct = overhead,
      predictedHeavyCount = preds.size,
      estimatedCardinality = hll.estimateCardinality(),
      sketchMemoryBytes = cms.memoryBytes + hll.memoryBytes + res.memoryBytes
    )
  }

  def runParquetTrial(spark: SparkSession, parquetPath: String, keyCol: String, skew: Double, stride: Int = 1): JvmScanResult = {
    val cfg = SketchExtensionConfig.fromSpark(spark)

    val t0 = System.nanoTime()
    val baseCount = spark.read.parquet(parquetPath)
      .select(org.apache.spark.sql.functions.col(keyCol).cast(DataTypes.StringType))
      .rdd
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

    val t1 = System.nanoTime()
    val (cms, hll, res) = spark.read.parquet(parquetPath)
      .select(org.apache.spark.sql.functions.col(keyCol).cast(DataTypes.StringType))
      .rdd
      .mapPartitionsWithIndex { (partIdx, iter) =>
        val cmsLocal = new CountMinSketch(cfg.cmsWidth, cfg.cmsDepth, cfg.seed)
        val hllLocal = new HyperLogLog(cfg.hllPrecision, cfg.seed)
        val resLocal = new ReservoirSampler(cfg.reservoirSize, cfg.seed + partIdx)
        var idx = 0L
        while (iter.hasNext) {
          val row = iter.next()
          if (!row.isNullAt(0)) {
            val k = row.getString(0)
            if (stride <= 1 || (idx % stride == 0L)) {
              val h = MurmurHash3.stringHash(k, cfg.seed)
              cmsLocal.updateHash(h, stride.toLong)
              hllLocal.addHash(h ^ 0x9e3779b9)
              resLocal.add(k)
            }
            idx += 1L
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

    val overhead = if (baselineNs > 0L) (sketchNs - baselineNs).toDouble / baselineNs.toDouble * 100.0 else 0.0
    JvmScanResult(
      mode = "parquet_scan",
      skew = skew,
      stride = stride,
      numRecords = baseCount._1,
      baselineNanos = baselineNs,
      sketchNanos = sketchNs,
      overheadPct = overhead,
      predictedHeavyCount = preds.size,
      estimatedCardinality = hll.estimateCardinality(),
      sketchMemoryBytes = cms.memoryBytes + hll.memoryBytes + res.memoryBytes
    )
  }
}
