package io.mdspark.core

import java.nio.file.Path

import org.apache.spark.SparkContext

import io.mdspark.api.{SyncStrategy, Transport}

/** @param localSteps
  *   steps that each driver takes on its own rows before the models are averaged (FedAvg). None
  *   shares every step (Allreduce).
  */
final case class JobConfig(
    input: Path,
    sharedStorage: Path,
    output: Path,
    maxIterations: Int,
    tolerance: Double,
    seed: Long,
    initialState: Option[Array[Double]] = None,
    localSteps: Option[Int] = None
) {
  require(localSteps.forall(_ > 0), "a driver must take at least one local step")
}

/** One round of synchronisation. With FedAvg, `computeTime` covers all local steps of the round.
  *
  * Times in seconds. `syncTime` includes `barrierWait`, the time spent waiting for slower ranks.
  */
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
    hasConverged: Boolean,
    objective: Double,
    totalRows: Long,
    loadTime: Double,
    totalTime: Double,
    dataset: Option[Partitions],
    localRows: Option[Long],
    readyAtMs: Long,
    finishedAtMs: Long,
    processingTime: Double,
    featureCount: Int
) extends FinishedRun {
  override def rowsUsed: Option[Long] = Some(totalRows)
  override def features: Option[Int] = Some(featureCount)
  override def loadTimeMs: Option[Double] = Some(loadTime * 1000)
  override def stateBytes: Option[Long] = Some(state.length * 8L)
  override def converged: Option[Boolean] = Some(hasConverged)
  override def iterationsRun: Int = iterations.size
  override def finalObjective: Option[Double] = Some(objective)
  override def records: Seq[IterationRecord] = iterations
}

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
    val coordinator = transport.rank == 0
    val started = System.nanoTime()
    val shard = Shards.distribute(transport, config.input, config.sharedStorage)
    val context = shard.toOption.map(_ => spark())
    transport.barrier() // every driver has a Spark session
    val readyAtMs = System.currentTimeMillis()
    val data = shard.toOption.zip(context).map { case (path, context) =>
      val loadStarted = System.nanoTime()
      val loaded = workload.load(context, path)
      (loaded, seconds(loadStarted))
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

      val loopStarted = System.nanoTime()
      val records = Seq.newBuilder[IterationRecord]
      var iteration = 0
      var converged = false
      var objective = Double.PositiveInfinity
      while (iteration < config.maxIterations && !converged) {
        iteration += 1
        val iterationStarted = System.nanoTime()
        val update = config.localSteps match {
          case Some(steps) if !coordinator =>
            trainLocally(workload, config, state, iteration, steps, localUpdate)
          case _ => localUpdate(state)
        }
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
      val processingTime = seconds(loopStarted)
      val finishedAtMs = System.currentTimeMillis()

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
        totalTime,
        shard.left.toOption,
        data.map(_._1.rows),
        readyAtMs,
        finishedAtMs,
        processingTime,
        workload.features(state.length)
      )
      RunRecords.writeRank(config.output, workload, transport.rank, result)
      shard.left.foreach { p =>
        val mode =
          if (config.localSteps.isEmpty) sync.name else sync.name.replace("allreduce", "fedavg")
        RunRecords.writeManifest(config, workload, mode, transport.size - 1, p, result)
      }
      result
    } finally {
      data.foreach(_._1.close())
      shard.left.foreach(Partitioner.remove)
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

  /** One driver's part of a FedAvg round: the global step, applied `steps` times to this driver's
    * rows alone. All steps of a round use the round's number, and so the same learning rate.
    */
  private def trainLocally(
      workload: IterativeWorkload,
      config: JobConfig,
      state: Array[Double],
      round: Int,
      steps: Int,
      localUpdate: Array[Double] => Array[Double]
  ): Array[Double] = {
    val first = localUpdate(state)
    var last = first
    var model = workload.nextState(state, last, round, config.maxIterations)
    (1 until steps).foreach { _ =>
      last = localUpdate(model)
      model = workload.nextState(model, last, round, config.maxIterations)
    }
    workload.modelUpdate(model, first, last)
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
    def next =
      if (config.localSteps.isDefined) workload.averageModel(state, global)
      else workload.nextState(state, global, iteration, config.maxIterations)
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
