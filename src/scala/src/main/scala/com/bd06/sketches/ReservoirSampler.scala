package com.bd06.sketches

import scala.collection.mutable.ArrayBuffer
import scala.util.Random

/** Reservoir Sampling (Vitter's Algorithm L) with deterministic seed and weighted merge. */
final class ReservoirSampler(
    val size: Int = 1024,
    val seed: Int = 42
) extends Serializable {
  require(size > 0, "reservoir size must be positive")

  private val rng = new Random(seed)
  private val buffer = ArrayBuffer.empty[String]
  private var _count: Long = 0L
  private var _w: Double = 0.0
  private var _nextSkip: Long = 0L

  def count: Long = _count

  private def initAlgoL(): Unit = {
    val u = math.max(1e-16, rng.nextDouble())
    _w = math.exp(math.log(u) / size.toDouble)
    val u2 = math.max(1e-16, rng.nextDouble())
    val gap = math.floor(math.log(u2) / math.log(1.0 - _w)).toLong
    _nextSkip = _count + gap + 1L
  }

  @inline def add(item: String): Unit = {
    _count += 1L
    if (buffer.length < size) {
      buffer += item
      if (buffer.length == size) initAlgoL()
    } else if (_count == _nextSkip) {
      buffer(rng.nextInt(size)) = item
      val u = math.max(1e-16, rng.nextDouble())
      _w *= math.exp(math.log(u) / size.toDouble)
      val u2 = math.max(1e-16, rng.nextDouble())
      val gap = math.floor(math.log(u2) / math.log(1.0 - _w)).toLong
      _nextSkip = _count + gap + 1L
    }
  }

  def getSample: Seq[String] = buffer.toVector

  def getUniqueSample: Set[String] = buffer.toSet

  def countOccurrences(item: String): Int = buffer.count(_ == item)

  /** Merge two reservoirs proportionally to their stream counts. */
  def mergeInPlace(other: ReservoirSampler): ReservoirSampler = {
    if (other._count == 0L) return this
    if (_count == 0L) {
      buffer.clear()
      buffer ++= other.buffer.take(size)
      _count = other._count
      return this
    }
    val combined = ArrayBuffer.empty[String]
    val total = _count + other._count
    var i = 0
    val targetLen = math.min(size, (buffer.length + other.buffer.length))
    val leftIter = buffer.iterator
    val rightIter = other.buffer.iterator
    while (i < targetLen && (leftIter.hasNext || rightIter.hasNext)) {
      val pickLeft = if (!rightIter.hasNext) true
      else if (!leftIter.hasNext) false
      else rng.nextDouble() < (_count.toDouble / total.toDouble)
      if (pickLeft) combined += leftIter.next() else combined += rightIter.next()
      i += 1
    }
    buffer.clear()
    buffer ++= combined
    _count = total
    this
  }

  def memoryBytes: Long = buffer.length.toLong * 58L
}

