package com.bd06.spark

import org.apache.spark.scheduler.{SparkListener, SparkListenerStageCompleted, SparkListenerTaskEnd}

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

/**
 * SparkListener that records task execution times, shuffle bytes, and executor
 * task distribution both globally (backward-compatible API) and separately per
 * Spark stage ID.
 *
 * Separating task durations by stage ID avoids cross-stage pooling artifacts
 * (for example, dividing Stage-1 map task times by Stage-2/3 final aggregation
 * task times in two-phase salted GroupBy queries).
 *
 * Clamping note: `executorRunTime` is clamped to `math.max(1L, ms)` for ratio
 * calculations so sub-millisecond tasks never cause division by zero. Raw
 * unclamped durations are also retained per stage in `getStagesJson`.
 */
class StageMetricsCollector extends SparkListener {
  private val lock = new Object()

  // Backward-compatible global accumulators (all recorded tasks pooled)
  private val taskDurationsMs = ArrayBuffer.empty[Long]
  private var shuffleBytesWritten: Long = 0L
  private var shuffleBytesRead: Long = 0L

  // Per-stage accumulators keyed by Spark stageId
  private val stageDurationsMs = mutable.Map.empty[Int, ArrayBuffer[Long]]
  private val stageRawDurationsMs = mutable.Map.empty[Int, ArrayBuffer[Long]]
  private val stageShuffleWriteBytes = mutable.Map.empty[Int, Long]
  private val stageShuffleReadBytes = mutable.Map.empty[Int, Long]
  private val stageNames = mutable.Map.empty[Int, String]
  private val stageDeclaredNumTasks = mutable.Map.empty[Int, Int]
  private val stageExecutorTaskCounts = mutable.Map.empty[Int, mutable.Map[String, Int]]

  // Executor-level tracking keyed by (executorId, host)
  private val executorTaskCounts = mutable.Map.empty[(String, String), Int]
  private val executorRunTimeMs = mutable.Map.empty[(String, String), Long]

  def reset(): Unit = lock.synchronized {
    taskDurationsMs.clear()
    shuffleBytesWritten = 0L
    shuffleBytesRead = 0L

    stageDurationsMs.clear()
    stageRawDurationsMs.clear()
    stageShuffleWriteBytes.clear()
    stageShuffleReadBytes.clear()
    stageNames.clear()
    stageDeclaredNumTasks.clear()
    stageExecutorTaskCounts.clear()

    executorTaskCounts.clear()
    executorRunTimeMs.clear()
  }

  override def onStageCompleted(stageCompleted: SparkListenerStageCompleted): Unit = {
    if (stageCompleted == null || stageCompleted.stageInfo == null) return
    val info = stageCompleted.stageInfo
    lock.synchronized {
      val sid = info.stageId
      if (info.name != null) {
        stageNames(sid) = info.name
      }
      stageDeclaredNumTasks(sid) = info.numTasks
    }
  }

  override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
    if (taskEnd == null) return
    val metrics = taskEnd.taskMetrics
    if (metrics == null) return
    val info = taskEnd.taskInfo
    if (info != null && (info.failed || info.killed)) return

    val sid = taskEnd.stageId
    val rawMs = metrics.executorRunTime
    val clampedMs = math.max(1L, rawMs)
    val sw = if (metrics.shuffleWriteMetrics != null) metrics.shuffleWriteMetrics.bytesWritten else 0L
    val sr = if (metrics.shuffleReadMetrics != null) metrics.shuffleReadMetrics.totalBytesRead else 0L

    lock.synchronized {
      // Global (backward-compatible)
      taskDurationsMs += clampedMs
      shuffleBytesWritten += sw
      shuffleBytesRead += sr

      // Per-stage
      stageDurationsMs.getOrElseUpdate(sid, ArrayBuffer.empty[Long]) += clampedMs
      stageRawDurationsMs.getOrElseUpdate(sid, ArrayBuffer.empty[Long]) += rawMs
      stageShuffleWriteBytes(sid) = stageShuffleWriteBytes.getOrElse(sid, 0L) + sw
      stageShuffleReadBytes(sid) = stageShuffleReadBytes.getOrElse(sid, 0L) + sr

      // Executor distribution (only when real TaskInfo is present)
      if (info != null) {
        val execId = if (info.executorId != null) info.executorId else "unknown"
        val host = if (info.host != null) info.host else "unknown"
        val execKey = (execId, host)
        executorTaskCounts(execKey) = executorTaskCounts.getOrElse(execKey, 0) + 1
        executorRunTimeMs(execKey) = executorRunTimeMs.getOrElse(execKey, 0L) + rawMs

        val stageExecs = stageExecutorTaskCounts.getOrElseUpdate(sid, mutable.Map.empty[String, Int])
        stageExecs(execId) = stageExecs.getOrElse(execId, 0) + 1
      }
    }
  }

  // ------------------------------------------------------------------
  // Helpers
  // ------------------------------------------------------------------

  private def percentile(values: Seq[Long], p: Double): Double = {
    if (values.isEmpty) 0.0
    else {
      val sorted = values.sorted
      if (sorted.size == 1) sorted.head.toDouble
      else {
        val pos = p * (sorted.size - 1)
        val lo = math.floor(pos).toInt
        val hi = math.ceil(pos).toInt
        if (lo == hi) sorted(lo).toDouble
        else sorted(lo).toDouble + (pos - lo) * (sorted(hi) - sorted(lo)).toDouble
      }
    }
  }

  private def escapeJson(s: String): String = {
    val sb = new StringBuilder(s.length + 8)
    s.foreach {
      case '\\' => sb.append("\\\\")
      case '"'  => sb.append("\\\"")
      case '\b' => sb.append("\\b")
      case '\f' => sb.append("\\f")
      case '\n' => sb.append("\\n")
      case '\r' => sb.append("\\r")
      case '\t' => sb.append("\\t")
      case c if c < ' ' => sb.append(f"\\u${c.toInt}%04x")
      case c => sb.append(c)
    }
    sb.toString()
  }

  // ------------------------------------------------------------------
  // Backward-compatible global API (pooled across all stages)
  // ------------------------------------------------------------------

  def getTaskCount: Int = lock.synchronized { taskDurationsMs.size }

  def getMaxTaskTimeMs: Long = lock.synchronized {
    if (taskDurationsMs.isEmpty) 0L else taskDurationsMs.max
  }

  def getMedianTaskTimeMs: Double = lock.synchronized {
    percentile(taskDurationsMs, 0.5)
  }

  def getMaxMedianRatio: Double = lock.synchronized {
    val med = getMedianTaskTimeMs
    if (med <= 0.0) 1.0 else getMaxTaskTimeMs.toDouble / med
  }

  def getShuffleBytesWritten: Long = lock.synchronized { shuffleBytesWritten }

  def getShuffleBytesRead: Long = lock.synchronized { shuffleBytesRead }

  def getTotalShuffleBytes: Long = lock.synchronized { shuffleBytesWritten + shuffleBytesRead }

  // ------------------------------------------------------------------
  // Per-stage API
  // ------------------------------------------------------------------

  def getStageCount: Int = lock.synchronized { stageDurationsMs.size }

  def getStageIds: Array[Int] = lock.synchronized { stageDurationsMs.keys.toArray.sorted }

  def getStageName(stageId: Int): String = lock.synchronized {
    stageNames.getOrElse(stageId, "")
  }

  def getStageDeclaredNumTasks(stageId: Int): Int = lock.synchronized {
    stageDeclaredNumTasks.getOrElse(stageId, 0)
  }

  def getStageTaskCount(stageId: Int): Int = lock.synchronized {
    stageDurationsMs.get(stageId).map(_.size).getOrElse(0)
  }

  def getStageMinTaskTimeMs(stageId: Int): Long = lock.synchronized {
    stageDurationsMs.get(stageId).filter(_.nonEmpty).map(_.min).getOrElse(0L)
  }

  def getStageMaxTaskTimeMs(stageId: Int): Long = lock.synchronized {
    stageDurationsMs.get(stageId).filter(_.nonEmpty).map(_.max).getOrElse(0L)
  }

  def getStageMedianTaskTimeMs(stageId: Int): Double = lock.synchronized {
    stageDurationsMs.get(stageId).map(d => percentile(d, 0.5)).getOrElse(0.0)
  }

  def getStageP25TaskTimeMs(stageId: Int): Double = lock.synchronized {
    stageDurationsMs.get(stageId).map(d => percentile(d, 0.25)).getOrElse(0.0)
  }

  def getStageP75TaskTimeMs(stageId: Int): Double = lock.synchronized {
    stageDurationsMs.get(stageId).map(d => percentile(d, 0.75)).getOrElse(0.0)
  }

  def getStageMaxMedianRatio(stageId: Int): Double = lock.synchronized {
    val med = getStageMedianTaskTimeMs(stageId)
    if (med <= 0.0) 1.0 else getStageMaxTaskTimeMs(stageId).toDouble / med
  }

  def getStageTotalTaskTimeMs(stageId: Int): Long = lock.synchronized {
    stageDurationsMs.get(stageId).map(_.sum).getOrElse(0L)
  }

  def getStageShuffleBytesWritten(stageId: Int): Long = lock.synchronized {
    stageShuffleWriteBytes.getOrElse(stageId, 0L)
  }

  def getStageShuffleBytesRead(stageId: Int): Long = lock.synchronized {
    stageShuffleReadBytes.getOrElse(stageId, 0L)
  }

  /**
   * Select the primary shuffle/reduction stage using a deterministic heuristic:
   *  1. Among stages with `shuffleBytesRead > 0`, pick the stage with the
   *     largest `shuffleBytesRead` (tie-break: largest total task duration,
   *     then highest `stageId`).
   *  2. If no stage read shuffle bytes, pick the stage with the largest total
   *     task duration (tie-break: highest `stageId`).
   *  3. Return `-1` if no tasks have been recorded.
   */
  def getPrimaryShuffleStageId: Int = lock.synchronized {
    if (stageDurationsMs.isEmpty) return -1
    val sids = stageDurationsMs.keys.toSeq.filter(id => stageDurationsMs(id).nonEmpty)
    if (sids.isEmpty) return -1

    val readStages = sids.filter(id => stageShuffleReadBytes.getOrElse(id, 0L) > 0L)
    if (readStages.nonEmpty) {
      readStages.maxBy(id => (stageShuffleReadBytes.getOrElse(id, 0L), stageDurationsMs(id).sum, id))
    } else {
      sids.maxBy(id => (stageDurationsMs(id).sum, id))
    }
  }

  def getStagesJson: String = lock.synchronized {
    val sids = stageDurationsMs.keys.toSeq.sorted
    val entries = sids.map { sid =>
      val clamped = stageDurationsMs(sid)
      val raw = stageRawDurationsMs.getOrElse(sid, ArrayBuffer.empty[Long])
      val name = escapeJson(stageNames.getOrElse(sid, ""))
      val declared = stageDeclaredNumTasks.getOrElse(sid, 0)
      val minMs = if (clamped.nonEmpty) clamped.min else 0L
      val maxMs = if (clamped.nonEmpty) clamped.max else 0L
      val p25 = percentile(clamped, 0.25)
      val med = percentile(clamped, 0.5)
      val p75 = percentile(clamped, 0.75)
      val ratio = if (med <= 0.0) 1.0 else maxMs.toDouble / med
      val totalMs = clamped.sum
      val sw = stageShuffleWriteBytes.getOrElse(sid, 0L)
      val sr = stageShuffleReadBytes.getOrElse(sid, 0L)
      val execMap = stageExecutorTaskCounts.getOrElse(sid, mutable.Map.empty[String, Int])
      val execJson = execMap.toSeq.sortBy(_._1).map { case (eid, cnt) =>
        s""""${escapeJson(eid)}": $cnt"""
      }.mkString("{", ", ", "}")
      val rawArr = raw.sorted.mkString("[", ", ", "]")
      val clampedArr = clamped.sorted.mkString("[", ", ", "]")

      s"""{"stageId": $sid, "name": "$name", "declaredNumTasks": $declared, "recordedTasks": ${clamped.size}, "minTaskMs": $minMs, "p25TaskMs": $p25, "medianTaskMs": $med, "p75TaskMs": $p75, "maxTaskMs": $maxMs, "maxMedianRatio": $ratio, "totalTaskMs": $totalMs, "shuffleBytesWritten": $sw, "shuffleBytesRead": $sr, "executorTaskCounts": $execJson, "taskDurationsMs": $clampedArr, "rawTaskDurationsMs": $rawArr}"""
    }
    entries.mkString("[", ", ", "]")
  }

  def getExecutorsJson: String = lock.synchronized {
    val entries = executorTaskCounts.toSeq.sortBy(_._1).map { case ((eid, host), cnt) =>
      val runMs = executorRunTimeMs.getOrElse((eid, host), 0L)
      s"""{"executorId": "${escapeJson(eid)}", "host": "${escapeJson(host)}", "taskCount": $cnt, "totalExecutorRunTimeMs": $runMs}"""
    }
    entries.mkString("[", ", ", "]")
  }
}

