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
    statistics: Array[Double],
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
        val loaded = workload.load(context, path)
        Some((loaded, seconds(loadStarted)))
      }

    try {
      val statistics = shareStatistics(transport, sync, data.map(_._1))
      val prepareStarted = System.nanoTime()
      data.foreach(_._1.prepare(statistics))
      val loadTime = data.fold(0.0)(_._2 + seconds(prepareStarted))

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
      var objective = Double.PositiveInfinity
      while (iteration < config.maxIterations && !converged) {
        iteration += 1
        val iterationStarted = System.nanoTime()
        val update = localUpdate(state)
        val computeTime = seconds(iterationStarted)

        val syncStarted = System.nanoTime()
        transport.barrier()
        val barrierWait = seconds(syncStarted)
        val global = sync.sync(update)
        // Only the coordinator decides, so all ranks hold the same state and stop together.
        val message = transport.broadcast(
          if (coordinator) decide(workload, config, state, global, objective, iteration)
          else Array.emptyDoubleArray,
          root = 0
        )
        val syncTime = seconds(syncStarted)

        val change = message(0)
        objective = message(1)
        state = message.drop(2)
        converged = change < config.tolerance
        records += IterationRecord(
          iteration,
          computeTime,
          syncTime,
          barrierWait,
          seconds(iterationStarted),
          change,
          objective
        )
      }
      val totalTime = seconds(started)

      // Outside the timed section: the loop's objective belongs to the state before the last step.
      val finalUpdate = sync.sync(localUpdate(state))
      val finalObjective = transport.broadcast(Array(workload.objective(finalUpdate)), root = 0)(0)
      if (workload.stopRule == StopRule.ObjectiveChange && !converged)
        converged = math.abs(objective - finalObjective) < config.tolerance
      val result = JobResult(
        state,
        statistics,
        records.result(),
        converged,
        finalObjective,
        rowsUsed,
        loadTime,
        totalTime
      )
      RunRecords.writeRank(config.output, workload, transport.rank, result)
      partitions.foreach { p =>
        RunRecords.writeManifest(config, workload, sync.name, transport.size - 1, p, result)
      }
      result
    } finally {
      data.foreach(_._1.close())
      if (coordinator) partitions.foreach(Partitioner.remove)
    }
  }

  /** Sums the drivers' statistics. The coordinator learns their length from rank 1. */
  private def shareStatistics(
      transport: Transport,
      sync: SyncStrategy,
      data: Option[DriverData]
  ): Array[Double] = {
    val own = data.map(_.statistics)
    val length = transport.broadcast(Array(own.fold(0.0)(_.length.toDouble)), root = 1)(0).toInt
    val values = own.getOrElse(new Array[Double](length))
    require(
      values.length == length,
      s"rank ${transport.rank} has ${values.length} statistics and rank 1 has $length: " +
        "do all rows have the same number of columns?"
    )
    if (length == 0) values else transport.broadcast(sync.sync(values), root = 0)
  }

  /** The change, the objective at `state`, and the next state, in one array. */
  private def decide(
      workload: IterativeWorkload,
      config: JobConfig,
      state: Array[Double],
      global: Array[Double],
      previousObjective: Double,
      iteration: Int
  ): Array[Double] = {
    val objective = workload.objective(global)
    def next = workload.nextState(state, global, iteration, config.maxIterations)
    workload.stopRule match {
      case StopRule.StateChange =>
        val stepped = next
        Array(distance(state, stepped), objective) ++ stepped
      case StopRule.ObjectiveChange =>
        val change = math.abs(previousObjective - objective)
        Array(change, objective) ++ (if (change < config.tolerance) state else next)
    }
  }

  private def distance(a: Array[Double], b: Array[Double]): Double =
    math.sqrt(a.indices.iterator.map(i => math.pow(b(i) - a(i), 2)).sum)

  private def seconds(since: Long): Double = (System.nanoTime() - since) / 1e9
}
