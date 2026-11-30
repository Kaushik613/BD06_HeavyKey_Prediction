package com.bd06.spark

import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}

import scala.collection.mutable.ArrayBuffer

/**
 * Lightweight SparkListener that records per-task execution time and shuffle
 * bytes from Spark's internal TaskMetrics for benchmark reporting.
 */
class StageMetricsCollector extends SparkListener {
  private val lock = new Object()
  private val taskDurationsMs = ArrayBuffer.empty[Long]
  private var shuffleBytesWritten: Long = 0L
  private var shuffleBytesRead: Long = 0L

  def reset(): Unit = lock.synchronized {
    taskDurationsMs.clear()
    shuffleBytesWritten = 0L
    shuffleBytesRead = 0L
  }

  override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
    val metrics = taskEnd.taskMetrics
    if (metrics != null) {
      lock.synchronized {
        taskDurationsMs += math.max(1L, metrics.executorRunTime)
        if (metrics.shuffleWriteMetrics != null) {
          shuffleBytesWritten += metrics.shuffleWriteMetrics.bytesWritten
        }
        if (metrics.shuffleReadMetrics != null) {
          shuffleBytesRead += metrics.shuffleReadMetrics.totalBytesRead
        }
      }
    }
  }

  def getTaskCount: Int = lock.synchronized { taskDurationsMs.size }

  def getMaxTaskTimeMs: Long = lock.synchronized {
    if (taskDurationsMs.isEmpty) 0L else taskDurationsMs.max
  }

  def getMedianTaskTimeMs: Double = lock.synchronized {
    if (taskDurationsMs.isEmpty) 0.0
    else {
      val sorted = taskDurationsMs.sorted
      val n = sorted.size
      if (n % 2 == 1) sorted(n / 2).toDouble
      else (sorted(n / 2 - 1) + sorted(n / 2)) / 2.0
    }
  }

  def getMaxMedianRatio: Double = lock.synchronized {
    val med = getMedianTaskTimeMs
    if (med <= 0.0) 1.0 else getMaxTaskTimeMs.toDouble / med
  }

  def getShuffleBytesWritten: Long = lock.synchronized { shuffleBytesWritten }

  def getShuffleBytesRead: Long = lock.synchronized { shuffleBytesRead }

  def getTotalShuffleBytes: Long = lock.synchronized { shuffleBytesWritten + shuffleBytesRead }
}

