package com.bd06.sketches

import scala.collection.mutable.ArrayBuffer
import scala.util.Random

/** Reservoir Sampling (Vitter's Algorithm R) with deterministic seed and weighted merge. */
final class ReservoirSampler(
    val size: Int = 1024,
    val seed: Int = 42
) extends Serializable {
  require(size > 0, "reservoir size must be positive")

  private val rng = new Random(seed)
  private val buffer = ArrayBuffer.empty[String]
  private var _count: Long = 0L

  def count: Long = _count

  def add(item: String): Unit = {
    _count += 1L
    if (buffer.length < size) {
      buffer += item
    } else {
      val j = math.abs(rng.nextLong()) % _count
      if (j < size) {
        buffer(j.toInt) = item
      }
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

