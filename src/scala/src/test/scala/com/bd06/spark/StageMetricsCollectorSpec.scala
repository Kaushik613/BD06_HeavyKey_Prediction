package org.apache.spark {
  import org.apache.spark.executor.TaskMetrics
  import org.apache.spark.scheduler.{StageInfo, TaskInfo, TaskLocality}

  object Bd06TestEventFactory {
    def taskMetrics(
        runTimeMs: Long,
        shuffleWriteBytes: Long,
        shuffleReadRemoteBytes: Long,
        shuffleReadLocalBytes: Long = 0L
    ): TaskMetrics = {
      val m = TaskMetrics.empty
      m.setExecutorRunTime(runTimeMs)
      if (shuffleWriteBytes > 0L) {
        m.shuffleWriteMetrics.incBytesWritten(shuffleWriteBytes)
      }
      if (shuffleReadRemoteBytes > 0L) {
        m.shuffleReadMetrics.incRemoteBytesRead(shuffleReadRemoteBytes)
      }
      if (shuffleReadLocalBytes > 0L) {
        m.shuffleReadMetrics.incLocalBytesRead(shuffleReadLocalBytes)
      }
      m
    }

    def taskInfo(
        taskId: Long,
        index: Int,
        executorId: String,
        host: String,
        failed: Boolean = false,
        killed: Boolean = false
    ): TaskInfo = {
      val info = new TaskInfo(
        taskId = taskId,
        index = index,
        attemptNumber = 0,
        partitionId = index,
        launchTime = 0L,
        executorId = executorId,
        host = host,
        taskLocality = TaskLocality.NODE_LOCAL,
        speculative = false
      )
      if (failed) info.markFinished(TaskState.FAILED, 10L)
      else if (killed) info.markFinished(TaskState.KILLED, 10L)
      else info.markFinished(TaskState.FINISHED, 10L)
      info
    }

    def stageInfo(stageId: Int, name: String, numTasks: Int): StageInfo = {
      new StageInfo(
        stageId = stageId,
        attemptId = 0,
        name = name,
        numTasks = numTasks,
        rddInfos = Seq.empty,
        parentIds = Seq.empty,
        details = "",
        taskMetrics = null,
        resourceProfileId = 0
      )
    }
  }
}

package com.bd06.spark {
  import org.apache.spark.executor.TaskMetrics
  import org.apache.spark.scheduler.{SparkListenerStageCompleted, SparkListenerTaskEnd, TaskInfo}
  import org.apache.spark.{Bd06TestEventFactory, Success, TaskEndReason}
  import org.scalatest.funsuite.AnyFunSuite

  class StageMetricsCollectorSpec extends AnyFunSuite {

    private def makeTaskEnd(
        stageId: Int,
        metrics: TaskMetrics,
        info: TaskInfo = null,
        reason: TaskEndReason = Success
    ): SparkListenerTaskEnd = {
      SparkListenerTaskEnd(
        stageId = stageId,
        stageAttemptId = 0,
        taskType = "ShuffleMapTask",
        reason = reason,
        taskInfo = info,
        taskExecutorMetrics = null,
        taskMetrics = metrics
      )
    }

    test("tracks task durations and skew ratios separately per stage without pooling distortion") {
      val collector = new StageMetricsCollector()

      // Stage 0: heavy map stage (4 tasks around 200-220 ms) writing shuffle
      val mapTimes = Seq(200L, 220L, 210L, 205L)
      mapTimes.zipWithIndex.foreach { case (ms, i) =>
        collector.onTaskEnd(
          makeTaskEnd(
            stageId = 0,
            metrics = Bd06TestEventFactory.taskMetrics(ms, shuffleWriteBytes = 25000L, shuffleReadRemoteBytes = 0L),
            info = Bd06TestEventFactory.taskInfo(i, i, if (i % 2 == 0) "0" else "1", "127.0.0.1")
          )
        )
      }

      // Stage 1: intermediate shuffle-reduce stage (4 tasks around 20-26 ms) reading 100 KB shuffle
      val redTimes = Seq(20L, 26L, 22L, 24L)
      redTimes.zipWithIndex.foreach { case (ms, i) =>
        collector.onTaskEnd(
          makeTaskEnd(
            stageId = 1,
            metrics = Bd06TestEventFactory.taskMetrics(ms, shuffleWriteBytes = 1000L, shuffleReadRemoteBytes = 15000L, shuffleReadLocalBytes = 10000L),
            info = Bd06TestEventFactory.taskInfo(10 + i, i, if (i % 2 == 0) "0" else "1", "127.0.0.1")
          )
        )
      }

      // Stage 2: tiny final aggregation stage (4 tasks, 1-2 ms) reading 4 KB shuffle
      val finTimes = Seq(1L, 2L, 1L, 2L)
      finTimes.zipWithIndex.foreach { case (ms, i) =>
        collector.onTaskEnd(
          makeTaskEnd(
            stageId = 2,
            metrics = Bd06TestEventFactory.taskMetrics(ms, shuffleWriteBytes = 0L, shuffleReadRemoteBytes = 1000L),
            info = Bd06TestEventFactory.taskInfo(20 + i, i, "0", "127.0.0.1")
          )
        )
      }

      // Stage metadata events
      collector.onStageCompleted(
        SparkListenerStageCompleted(Bd06TestEventFactory.stageInfo(0, "map stage \"quoted\"", 4))
      )
      collector.onStageCompleted(
        SparkListenerStageCompleted(Bd06TestEventFactory.stageInfo(1, "reduce stage", 4))
      )

      assert(collector.getStageCount == 3)
      assert(collector.getStageIds.sameElements(Array(0, 1, 2)))
      assert(collector.getStageName(0) == "map stage \"quoted\"")
      assert(collector.getStageDeclaredNumTasks(0) == 4)

      // Stage 0 median = (205 + 210) / 2 = 207.5, max = 220 -> ratio ~1.0602 (NOT ~10x!)
      assert(collector.getStageTaskCount(0) == 4)
      assert(collector.getStageMaxTaskTimeMs(0) == 220L)
      assert(math.abs(collector.getStageMedianTaskTimeMs(0) - 207.5) < 1e-6)
      assert(math.abs(collector.getStageMaxMedianRatio(0) - (220.0 / 207.5)) < 1e-6)
      assert(collector.getStageShuffleBytesWritten(0) == 100000L)
      assert(collector.getStageShuffleBytesRead(0) == 0L)

      // Stage 1 median = (22 + 24) / 2 = 23.0, max = 26 -> ratio ~1.1304
      assert(collector.getStageTaskCount(1) == 4)
      assert(math.abs(collector.getStageMedianTaskTimeMs(1) - 23.0) < 1e-6)
      assert(math.abs(collector.getStageMaxMedianRatio(1) - (26.0 / 23.0)) < 1e-6)
      assert(collector.getStageShuffleBytesRead(1) == 100000L)
      assert(collector.getStageShuffleBytesWritten(1) == 4000L)

      // Stage 2 median = 1.5, max = 2 -> ratio ~1.3333
      assert(math.abs(collector.getStageMedianTaskTimeMs(2) - 1.5) < 1e-6)
      assert(math.abs(collector.getStageMaxMedianRatio(2) - (2.0 / 1.5)) < 1e-6)

      // Primary shuffle stage selects Stage 1 (highest shuffleBytesRead = 100,000 > 4,000)
      assert(collector.getPrimaryShuffleStageId == 1)

      // Global backward-compatible getters still match pooled behavior
      assert(collector.getTaskCount == 12)
      assert(collector.getMaxTaskTimeMs == 220L)
      assert(collector.getShuffleBytesWritten == 104000L)
      assert(collector.getShuffleBytesRead == 104000L)
      assert(collector.getTotalShuffleBytes == 208000L)
      // Pooled median across [1,1,2,2,20,22,24,26,200,205,210,220] = (22+24)/2 = 23 -> ratio = 220/23
      assert(math.abs(collector.getMaxMedianRatio - (220.0 / 23.0)) < 1e-6)

      // Executor JSON records 8 tasks on executor 0 and 4 tasks on executor 1
      val execJson = collector.getExecutorsJson
      assert(execJson.contains(""""executorId": "0""""))
      assert(execJson.contains(""""taskCount": 8"""))
      assert(execJson.contains(""""executorId": "1""""))
      assert(execJson.contains(""""taskCount": 4"""))

      // Stages JSON properly escapes quotes
      val stagesJson = collector.getStagesJson
      assert(stagesJson.contains("""map stage \"quoted\""""))
      assert(stagesJson.contains(""""stageId": 1"""))
    }

    test("handles null metrics/taskInfo, zero-ms clamping, failed tasks, and reset()") {
      val collector = new StageMetricsCollector()

      // Null event / null metrics safely ignored
      collector.onTaskEnd(null)
      collector.onStageCompleted(null)
      collector.onTaskEnd(makeTaskEnd(stageId = 0, metrics = null))

      // Failed and killed tasks ignored
      collector.onTaskEnd(
        makeTaskEnd(
          stageId = 0,
          metrics = Bd06TestEventFactory.taskMetrics(999L, 5000L, 5000L),
          info = Bd06TestEventFactory.taskInfo(1, 0, "0", "127.0.0.1", failed = true)
        )
      )
      collector.onTaskEnd(
        makeTaskEnd(
          stageId = 0,
          metrics = Bd06TestEventFactory.taskMetrics(888L, 4000L, 4000L),
          info = Bd06TestEventFactory.taskInfo(2, 1, "0", "127.0.0.1", killed = true)
        )
      )

      // Valid task with null taskInfo and 0 ms runtime (clamped to 1 ms, raw = 0 ms)
      collector.onTaskEnd(makeTaskEnd(stageId = 5, metrics = Bd06TestEventFactory.taskMetrics(0L, 123L, 0L), info = null))

      assert(collector.getTaskCount == 1)
      assert(collector.getStageCount == 1)
      assert(collector.getStageIds.sameElements(Array(5)))
      assert(collector.getStageMaxTaskTimeMs(5) == 1L)
      assert(collector.getStageMedianTaskTimeMs(5) == 1.0)
      assert(collector.getStageMaxMedianRatio(5) == 1.0)
      assert(collector.getStageShuffleBytesWritten(5) == 123L)
      assert(collector.getPrimaryShuffleStageId == 5)
      assert(collector.getStagesJson.contains(""""rawTaskDurationsMs": [0]"""))
      assert(collector.getExecutorsJson == "[]")

      // reset() clears everything
      collector.reset()
      assert(collector.getTaskCount == 0)
      assert(collector.getStageCount == 0)
      assert(collector.getPrimaryShuffleStageId == -1)
      assert(collector.getShuffleBytesWritten == 0L)
      assert(collector.getShuffleBytesRead == 0L)
      assert(collector.getTotalShuffleBytes == 0L)
      assert(collector.getStagesJson == "[]")
      assert(collector.getExecutorsJson == "[]")
    }

    test("primary shuffle stage falls back to highest total task time when no stage reads shuffle") {
      val collector = new StageMetricsCollector()
      collector.onTaskEnd(makeTaskEnd(stageId = 0, metrics = Bd06TestEventFactory.taskMetrics(50L, 0L, 0L)))
      collector.onTaskEnd(makeTaskEnd(stageId = 1, metrics = Bd06TestEventFactory.taskMetrics(150L, 0L, 0L)))
      assert(collector.getPrimaryShuffleStageId == 1)
    }
  }
}
