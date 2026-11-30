package com.bd06.sketches

import scala.util.hashing.MurmurHash3

/** Count-Min Sketch for streaming frequency estimation in Spark executors.
  *
  * Uses a flat 1-D Long array, power-of-2 bitmasking, and Kirsch-Mitzenmacher
  * double hashing derived from a single MurmurHash3.stringHash call + SplitMix32
  * second hash, reducing string hashing from `depth` calls to 1 call per key.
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

  private val table: Array[Long] = new Array[Long](depth * width)
  private val useMask: Boolean = (width & (width - 1)) == 0
  private val mask: Int = width - 1
  private var _totalCount: Long = 0L

  def totalCount: Long = _totalCount

  @inline private def mix32(x: Int): Int = {
    var z = x + 0x9e3779b9
    z = (z ^ (z >>> 16)) * 0x85ebca6b
    z = (z ^ (z >>> 13)) * 0xc2b2ae35
    z ^ (z >>> 16)
  }

  /** Update sketch with a precomputed 32-bit hash (zero string hashing). */
  @inline def updateHash(h1: Int, count: Long = 1L): Unit = {
    val h2 = mix32(h1)
    var i = 0
    var rowOffset = 0
    if (useMask) {
      while (i < depth) {
        val col = (h1 + i * h2) & mask
        table(rowOffset + col) += count
        rowOffset += width
        i += 1
      }
    } else {
      while (i < depth) {
        val col = ((h1 + i * h2) & 0x7fffffff) % width
        table(rowOffset + col) += count
        rowOffset += width
        i += 1
      }
    }
    _totalCount += count
  }

  def update(key: String, count: Long = 1L): Unit = {
    val h1 = MurmurHash3.stringHash(key, seed)
    updateHash(h1, count)
  }

  def estimate(key: String): Long = {
    val h1 = MurmurHash3.stringHash(key, seed)
    val h2 = mix32(h1)
    var minVal = Long.MaxValue
    var i = 0
    var rowOffset = 0
    if (useMask) {
      while (i < depth) {
        val v = table(rowOffset + ((h1 + i * h2) & mask))
        if (v < minVal) minVal = v
        rowOffset += width
        i += 1
      }
    } else {
      while (i < depth) {
        val v = table(rowOffset + (((h1 + i * h2) & 0x7fffffff) % width))
        if (v < minVal) minVal = v
        rowOffset += width
        i += 1
      }
    }
    minVal
  }

  /** Merge another CountMinSketch with identical dimensions into this sketch. */
  def mergeInPlace(other: CountMinSketch): CountMinSketch = {
    require(other.width == width && other.depth == depth, "CMS dimensions must match for merge")
    var idx = 0
    val len = table.length
    while (idx < len) {
      table(idx) += other.table(idx)
      idx += 1
    }
    _totalCount += other._totalCount
    this
  }

  def memoryBytes: Long = depth.toLong * width.toLong * 8L
}

