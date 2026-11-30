package com.bd06.sketches

import scala.util.hashing.MurmurHash3

/** HyperLogLog cardinality estimator (Flajolet et al., 2007) for Spark executors. */
final class HyperLogLog(
    val precision: Int = 12,
    val seed: Int = 42
) extends Serializable {
  require(precision >= 4 && precision <= 18, "precision must be between 4 and 18")

  val m: Int = 1 << precision
  private val registers: Array[Byte] = new Array[Byte](m)

  private val alpha: Double = m match {
    case 16 => 0.673
    case 32 => 0.697
    case 64 => 0.709
    case _  => 0.7213 / (1.0 + 1.079 / m.toDouble)
  }

  private val remainingBits: Int = 32 - precision
  private val remainingMask: Int = (1 << remainingBits) - 1

  /** Add an element using a precomputed 32-bit hash (zero string hashing). */
  @inline def addHash(h: Int): Unit = {
    val idx = h >>> remainingBits
    val w = h & remainingMask
    val rank = if (w == 0) remainingBits + 1 else Integer.numberOfLeadingZeros(w) - precision + 1
    val rankByte = (if (rank > 127) 127 else rank).toByte
    if (rankByte > registers(idx)) {
      registers(idx) = rankByte
    }
  }

  def add(key: String): Unit = {
    addHash(MurmurHash3.stringHash(key, seed))
  }

  def estimateCardinality(): Double = {
    var indicator = 0.0
    var zeros = 0
    var i = 0
    while (i < m) {
      val r = registers(i).toInt & 0xff
      indicator += math.pow(2.0, -r.toDouble)
      if (r == 0) zeros += 1
      i += 1
    }
    val rawEstimate = alpha * m.toDouble * m.toDouble / indicator
    if (rawEstimate <= 2.5 * m.toDouble) {
      if (zeros > 0) m.toDouble * math.log(m.toDouble / zeros.toDouble) else rawEstimate
    } else {
      val two32 = 4294967296.0
      if (rawEstimate > two32 / 30.0) {
        -two32 * math.log(1.0 - rawEstimate / two32)
      } else {
        rawEstimate
      }
    }
  }

  /** Merge another HyperLogLog with identical precision into this instance. */
  def mergeInPlace(other: HyperLogLog): HyperLogLog = {
    require(other.precision == precision, "HLL precision must match for merge")
    var i = 0
    while (i < m) {
      if (other.registers(i) > registers(i)) {
        registers(i) = other.registers(i)
      }
      i += 1
    }
    this
  }

  def memoryBytes: Long = m.toLong
}

