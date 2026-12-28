package io.mdspark.core

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}

import org.apache.spark.SparkContext

import io.mdspark.api.{SyncStrategy, Transport}

final case class JobConfig(
    input: Path,
    sharedStorage: Path,
    output: Path,
    maxIterations: Int,
    tolerance: Double,
    seed: Long,
    initialState: Option[Array[Double]] = None
)

/** Times in seconds. `syncTime` includes `barrierWait`, the time spent waiting for slower ranks. */
final case class IterationRecord(
    iteration: Int,
    computeTime: Double,
    syncTime: Double,
    barrierWait: Double,
    totalTime: Double,
    change: Double,
    objective: Double
)

final case class JobResult(
    state: Array[Double],
    iterations: Seq[IterationRecord],
    converged: Boolean,
    finalObjective: Double,
    rowsUsed: Long,
    loadTime: Double,
    totalTime: Double
)

/** The coordinator (rank 0) and driver (ranks 1 to N) sides of an iterative job (spec §4.2). */
object IterativeJob {

  /** `spark` is called on drivers only. */
  def run(
      transport: Transport,
      sync: SyncStrategy,
      workload: IterativeWorkload,
      config: JobConfig,
      spark: () => SparkContext
  ): JobResult = {
    require(transport.size >= 2, "a job needs a coordinator and at least one driver (2 ranks)")
    val coordinator = transport.rank == 0
    val started = System.nanoTime()

    val partitions =
      if (coordinator)
        Some(Partitioner.split(config.input, transport.size - 1, config.sharedStorage))
      else None
    val paths = new String(
      transport.broadcastBytes(
        partitions.fold(Array.emptyByteArray)(_.files.mkString("\n").getBytes(UTF_8)),
        root = 0
      ),
      UTF_8
    ).split('\n')

    val data =
      if (coordinator) None
      else {
        val path = Paths.get(paths(transport.rank - 1))
        require(
          Files.exists(path),
          s"$path is not visible on rank ${transport.rank}: is the storage shared?"
        )
        val context = spark()
        val loadStarted = System.nanoTime()
        Some((workload.load(context, path), seconds(loadStarted)))
      }

    try {
      // Rank 1 seeds every driver. It also acts as the ready barrier (MDS-EXE-007).
      val rowsUsed = transport.allreduceSum(Array(data.fold(0.0)(_._1.rows.toDouble)))(0).toLong
      var state = transport.broadcast(
        if (transport.rank == 1)
          config.initialState.getOrElse(data.get._1.initialState(config.seed))
        else Array.emptyDoubleArray,
        root = 1
      )
      val updateLength = workload.updateLength(state.length)

      def localUpdate(at: Array[Double]): Array[Double] =
        data.fold(new Array[Double](updateLength))(_._1.localUpdate(at))

      val records = Seq.newBuilder[IterationRecord]
      var iteration = 0
      var converged = false
      while (iteration < config.maxIterations && !converged) {
        iteration += 1
        val iterationStarted = System.nanoTime()
        val update = localUpdate(state)
        val computeTime = seconds(iterationStarted)

        val syncStarted = System.nanoTime()
        transport.barrier()
        val barrierWait = seconds(syncStarted)
        val global = sync.sync(update)
        // The coordinator computes the step, so all ranks hold the same state and the same decision.
        val next = transport.broadcast(
          if (coordinator) workload.nextState(state, global) else Array.emptyDoubleArray,
          root = 0
        )
        val syncTime = seconds(syncStarted)

        val change = workload.change(state, next)
        converged = change < config.tolerance
        state = next
        records += IterationRecord(
          iteration,
          computeTime,
          syncTime,
          barrierWait,
          seconds(iterationStarted),
          change,
          workload.objective(global)
        )
      }
      val totalTime = seconds(started)

      // Outside the timed section: the loop's objective belongs to the state before the last step.
      val finalObjective = workload.objective(sync.sync(localUpdate(state)))
      val result = JobResult(
        state,
        records.result(),
        converged,
        finalObjective,
        rowsUsed,
        data.fold(0.0)(_._2),
        totalTime
      )
      RunRecords.writeRank(config.output, workload.name, transport.rank, result)
      partitions.foreach { p =>
        RunRecords.writeManifest(config, workload, sync.name, transport.size - 1, p, result)
      }
      result
    } finally {
      data.foreach(_._1.close())
      if (coordinator) partitions.foreach(Partitioner.remove)
    }
  }

  private def seconds(since: Long): Double = (System.nanoTime() - since) / 1e9
}
