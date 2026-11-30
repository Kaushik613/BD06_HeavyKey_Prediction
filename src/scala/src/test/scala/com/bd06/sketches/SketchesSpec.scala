package com.bd06.sketches

import org.scalatest.funsuite.AnyFunSuite

class SketchesSpec extends AnyFunSuite {

  test("CountMinSketch never underestimates and supports merge") {
    val cms1 = new CountMinSketch(width = 1024, depth = 4, seed = 42)
    val cms2 = new CountMinSketch(width = 1024, depth = 4, seed = 42)
    cms1.update("hot_key", 150)
    cms2.update("hot_key", 200)
    cms1.update("cold_key", 5)

    val merged = cms1.mergeInPlace(cms2)
    assert(merged.totalCount == 355L)
    assert(merged.estimate("hot_key") >= 350L)
    assert(merged.estimate("cold_key") >= 5L)
  }

  test("HyperLogLog estimates cardinality within reasonable error and merges") {
    val hll1 = new HyperLogLog(precision = 12, seed = 42)
    val hll2 = new HyperLogLog(precision = 12, seed = 42)
    (0 until 1500).foreach(i => hll1.add(s"k_$i"))
    (1000 until 2500).foreach(i => hll2.add(s"k_$i"))

    val merged = hll1.mergeInPlace(hll2)
    val est = merged.estimateCardinality()
    assert(est >= 2200.0 && est <= 2800.0, s"Expected ~2500, got $est")
  }

  test("ReservoirSampler respects capacity and captures dominant key") {
    val rs = new ReservoirSampler(size = 200, seed = 42)
    (0 until 5000).foreach { i =>
      if (i % 10 == 0) rs.add("rare") else rs.add("dominant")
    }
    assert(rs.count == 5000L)
    assert(rs.getSample.size == 200)
    assert(rs.countOccurrences("dominant") >= 150)
  }

  test("HeavyKeyPredictor detects skewed heavy keys with bounded confidence") {
    val cms = new CountMinSketch(width = 2048, depth = 5, seed = 42)
    val hll = new HyperLogLog(precision = 12, seed = 42)
    val res = new ReservoirSampler(size = 512, seed = 42)

    val keys = Seq.fill(3000)("heavy_1") ++ (0 until 100).flatMap(i => Seq.fill(20)(s"norm_$i"))
    keys.foreach { k =>
      cms.update(k)
      hll.add(k)
      res.add(k)
    }

    val predictor = new HeavyKeyPredictor(cms, hll, res, thresholdMultiplier = 5.0)
    val preds = predictor.predict()
    assert(preds.exists(_.key == "heavy_1"))
    preds.foreach { p =>
      assert(p.confidenceScore >= 0.0 && p.confidenceScore <= 1.0)
    }
  }
}

