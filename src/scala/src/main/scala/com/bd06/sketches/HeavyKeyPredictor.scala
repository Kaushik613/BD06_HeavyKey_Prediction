package com.bd06.sketches

final case class HeavyKeyPrediction(
    key: String,
    estimatedFrequency: Long,
    confidenceScore: Double
)

/** Combines CMS, HLL, and Reservoir Sampling to predict heavy keys with confidence scores. */
final class HeavyKeyPredictor(
    val cms: CountMinSketch,
    val hll: HyperLogLog,
    val reservoir: ReservoirSampler,
    val thresholdMultiplier: Double = 5.0
) extends Serializable {

  def getThreshold: Double = {
    val total = cms.totalCount
    if (total == 0L) 0.0
    else {
      val card = math.max(1.0, hll.estimateCardinality())
      thresholdMultiplier * (total.toDouble / card)
    }
  }

  def predict(): Seq[HeavyKeyPrediction] = {
    val total = cms.totalCount
    if (total == 0L) return Seq.empty

    val threshold = getThreshold
    val candidates = reservoir.getUniqueSample
    val out = scala.collection.mutable.ArrayBuffer.empty[HeavyKeyPrediction]

    candidates.foreach { key =>
      val estFreq = cms.estimate(key)
      if (estFreq.toDouble >= threshold) {
        val score = computeConfidence(
          estFreq = estFreq,
          threshold = threshold,
          totalCount = total,
          reservoirCount = reservoir.countOccurrences(key),
          reservoirSize = reservoir.size
        )
        out += HeavyKeyPrediction(key, estFreq, score)
      }
    }

    out.sortBy(p => (-p.confidenceScore, -p.estimatedFrequency, p.key)).toVector
  }

  private def computeConfidence(
      estFreq: Long,
      threshold: Double,
      totalCount: Long,
      reservoirCount: Int,
      reservoirSize: Int
  ): Double = {
    val freqRatio = if (threshold > 0.0) math.min(1.0, estFreq.toDouble / (2.0 * threshold)) else 1.0
    val expected = if (totalCount > 0L) math.max(1.0, reservoirSize.toDouble * (threshold / totalCount.toDouble)) else 1.0
    val resRatio = math.min(1.0, reservoirCount.toDouble / expected)
    val raw = 0.7 * freqRatio + 0.3 * resRatio
    val bounded = math.min(1.0, math.max(0.0, raw))
    math.round(bounded * 10000.0) / 10000.0
  }
}

