package com.bd06.sketches

import scala.util.hashing.MurmurHash3

/** Count-Min Sketch for streaming frequency estimation in Spark executors.
  *
  * Guarantees estimate(key) >= trueCount(key) for non-negative increments.
  */
final class CountMinSketch(
    val width: Int = 4096,
    val depth: Int = 5,
    val seed: Int = 42
) extends Serializable {
  require(width > 0, "width must be positive")
  require(depth > 0, "depth must be positive")

  private val table: Array[Array[Long]] = Array.ofDim[Long](depth, width)
  private var _totalCount: Long = 0L

  def totalCount: Long = _totalCount

  private def hash(key: String, row: Int): Int = {
    val h = MurmurHash3.stringHash(key, seed + row)
    val unsigned = h & 0x7fffffff
    unsigned % width
  }

  def update(key: String, count: Long = 1L): Unit = {
    var i = 0
    while (i < depth) {
      val col = hash(key, i)
      table(i)(col) += count
      i += 1
    }
    _totalCount += count
  }

  def estimate(key: String): Long = {
    var minVal = Long.MaxValue
    var i = 0
    while (i < depth) {
      val v = table(i)(hash(key, i))
      if (v < minVal) minVal = v
      i += 1
    }
    minVal
  }

  /** Merge another CountMinSketch with identical dimensions into this sketch. */
  def mergeInPlace(other: CountMinSketch): CountMinSketch = {
    require(other.width == width && other.depth == depth, "CMS dimensions must match for merge")
    var i = 0
    while (i < depth) {
      var j = 0
      while (j < width) {
        table(i)(j) += other.table(i)(j)
        j += 1
      }
      i += 1
    }
    _totalCount += other._totalCount
    this
  }

  def memoryBytes: Long = depth.toLong * width.toLong * 8L
}

