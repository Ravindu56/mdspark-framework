package io.mdspark.core

import java.nio.file.Path

import org.apache.spark.SparkContext

import io.mdspark.api.{SyncStrategy, Transport}

final case class JobConfig(
    input: Path,
    sharedStorage: Path,
    output: Path,
    maxIterations: Int,
    tolerance: Double,
    seed: Long,
    initialState: Option[Array[Double]] = None,
    mode: SyncMode = SyncMode.Allreduce
)

/** One round of synchronisation. With FedAvg, `computeTime` covers all local steps of the round.
  *
  * With the parameter server, the drivers' records are their own rounds. `change` and `objective`
  * are the server's latest values. The coordinator has a record for each round that all drivers
  * finished.
  *
  * Without synchronisation, `change` and `objective` cover the driver's own rows only, and the
  * coordinator has no records.
  *
  * Times in seconds. `syncTime` includes `barrierWait`, the time spent waiting for slower ranks.
  *
  * @param staleness
  *   steps that the parameter server took while this driver computed. 0 in the other modes.
  */
final case class IterationRecord(
    iteration: Int,
    computeTime: Double,
    syncTime: Double,
    barrierWait: Double,
    totalTime: Double,
    change: Double,
    objective: Double,
    staleness: Int = 0
)

/** @param iterationsRun
  *   rounds that every driver finished, or the iterations of the slowest driver to converge if the
  *   drivers trained alone
  */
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
    featureCount: Int,
    override val iterationsRun: Int,
    override val cacheOnDiskMib: Option[Double]
) extends FinishedRun {
  override def rowsUsed: Option[Long] = Some(totalRows)
  override def features: Option[Int] = Some(featureCount)
  override def loadTimeMs: Option[Double] = Some(loadTime * 1000)
  override def stateBytes: Option[Long] = Some(state.length * 8L)
  override def converged: Option[Boolean] = Some(hasConverged)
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
      val initial = transport.broadcast(
        if (transport.rank == 1)
          config.initialState.getOrElse(data.get._1.initialState(config.seed))
        else Array.emptyDoubleArray,
        root = 1
      )
      val updateLength = workload.updateLength(initial.length)

      def localUpdate(at: Array[Double]): Array[Double] =
        data.fold(new Array[Double](updateLength))(_._1.localUpdate(at))

      val loopStarted = System.nanoTime()
      val training = config.mode match {
        case SyncMode.ParameterServer(bound) if coordinator =>
          serve(transport, workload, config, bound, initial)
        case _: SyncMode.ParameterServer => work(transport, config, initial, localUpdate)
        case SyncMode.Independent        =>
          trainAlone(transport, sync, workload, config, initial, localUpdate)
        case _ => trainInStep(transport, sync, workload, config, initial, localUpdate)
      }
      import training.{objective, state}
      var converged = training.converged
      val totalTime = seconds(started)
      val processingTime = seconds(loopStarted)
      val finishedAtMs = System.currentTimeMillis()
      val cacheOnDisk = context.map(cacheOnDiskMib)

      // Outside the timed section: the loop's objective belongs to the state before the last step.
      val finalUpdate = sync.sync(localUpdate(state))
      val finalObjective = transport.broadcast(Array(workload.objective(finalUpdate)), root = 0)(0)
      if (workload.stopRule == StopRule.ObjectiveChange && !converged)
        converged = math.abs(objective - finalObjective) < config.tolerance
      val result = JobResult(
        state,
        statistics,
        training.records,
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
        workload.features(state.length),
        training.iterations,
        cacheOnDisk
      )
      RunRecords.writeRank(config.output, workload, transport.rank, result)
      shard.left.foreach { p =>
        val mode =
          config.mode match {
            case SyncMode.Allreduce => sync.name
            case _: SyncMode.FedAvg => sync.name.replace("allreduce", "fedavg")
            case _                  => config.mode.strategy
          }
        RunRecords.writeManifest(config, workload, mode, transport.size - 1, p, result)
      }
      result
    } finally {
      data.foreach(_._1.close())
      shard.left.foreach(Partitioner.remove)
    }
  }

  /** What the training loop leaves on every rank. Only the records differ between ranks. */
  private final case class Training(
      state: Array[Double],
      records: Seq[IterationRecord],
      converged: Boolean,
      objective: Double,
      iterations: Int
  )

  /** Allreduce and FedAvg: all ranks go through the iterations together. */
  private def trainInStep(
      transport: Transport,
      sync: SyncStrategy,
      workload: IterativeWorkload,
      config: JobConfig,
      initial: Array[Double],
      localUpdate: Array[Double] => Array[Double]
  ): Training = {
    val coordinator = transport.rank == 0
    var state = initial
    val records = Seq.newBuilder[IterationRecord]
    var iteration = 0
    var converged = false
    var objective = Double.PositiveInfinity
    while (iteration < config.maxIterations && !converged) {
      iteration += 1
      val iterationStarted = System.nanoTime()
      val update = config.mode match {
        case SyncMode.FedAvg(steps) if !coordinator =>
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
    Training(state, records.result(), converged, objective, iteration)
  }

  /** No synchronisation until every driver has finished. Then the models are averaged once, as in
    * FedAvg.
    */
  private def trainAlone(
      transport: Transport,
      sync: SyncStrategy,
      workload: IterativeWorkload,
      config: JobConfig,
      initial: Array[Double],
      localUpdate: Array[Double] => Array[Double]
  ): Training = {
    val driver = transport.rank > 0
    var state = initial
    var update = new Array[Double](workload.updateLength(initial.length))
    val records = Seq.newBuilder[IterationRecord]
    var iteration = 0
    var converged = false
    var objective = Double.PositiveInfinity
    while (driver && iteration < config.maxIterations && !converged) {
      iteration += 1
      val started = System.nanoTime()
      update = localUpdate(state)
      val decision = decide(workload, config, state, update, objective, iteration)
      val change = decision(0)
      objective = decision(1)
      state = decision.drop(2)
      converged = change < config.tolerance
      val time = seconds(started)
      records += IterationRecord(iteration, time, 0, 0, time, change, objective)
    }
    val sum = sync.sync(if (driver) workload.modelUpdate(state, update, update) else update)
    val model = transport.broadcast(
      if (driver) Array.emptyDoubleArray else workload.averageModel(initial, sum),
      root = 0
    )
    // Iterations of each rank, then the number of drivers that converged.
    val ends = new Array[Double](transport.size + 1)
    ends(transport.rank) = iteration
    if (converged) ends(transport.size) = 1
    val all = transport.allreduceSum(ends)
    Training(
      model,
      records.result(),
      converged = all.last == transport.size - 1,
      objective = Double.PositiveInfinity, // no objective of a common model exists before the end
      iterations = all.init.max.toInt
    )
  }

  // A reply holds four values (stop, staleness, change, objective), the seconds for which the server
  // held the driver back, and then the state.
  private val ReplyHeader = 5

  /** The coordinator's side of the parameter server. */
  private def serve(
      transport: Transport,
      workload: IterativeWorkload,
      config: JobConfig,
      stalenessBound: Int,
      initial: Array[Double]
  ): Training = {
    val server = new ParameterServer(
      workload,
      initial,
      transport.size - 1,
      config.maxIterations,
      config.tolerance,
      stalenessBound
    )
    val updateLength = workload.updateLength(initial.length)
    val arrivals = new Array[Long](transport.size)
    val records = Seq.newBuilder[IterationRecord]
    var roundStarted = System.nanoTime()
    while (!server.finished) {
      val (rank, update) = transport.receiveAny(updateLength)
      arrivals(rank) = System.nanoTime()
      val roundsBefore = server.completedRounds
      server.push(rank, update).foreach { reply =>
        val header = Array(
          if (reply.stop) 1.0 else 0.0,
          reply.staleness.toDouble,
          server.change,
          server.objective,
          seconds(arrivals(reply.rank))
        )
        transport.send(header ++ server.state, reply.rank)
      }
      if (server.completedRounds > roundsBefore) {
        val time = seconds(roundStarted)
        roundStarted = System.nanoTime()
        records += IterationRecord(
          server.completedRounds,
          computeTime = 0,
          syncTime = time,
          barrierWait = 0,
          totalTime = time,
          server.change,
          server.objective
        )
      }
    }
    // The drivers stopped at different moments, so their states differ.
    val rounds = server.completedRounds
    val last = Array(if (server.converged) 1.0 else 0.0, server.objective, rounds.toDouble)
    transport.broadcast(last ++ server.state, root = 0)
    Training(server.state, records.result(), server.converged, server.objective, rounds)
  }

  /** A driver's side of the parameter server. */
  private def work(
      transport: Transport,
      config: JobConfig,
      initial: Array[Double],
      localUpdate: Array[Double] => Array[Double]
  ): Training = {
    var state = initial
    val records = Seq.newBuilder[IterationRecord]
    var iteration = 0
    var stop = false
    while (!stop) {
      iteration += 1
      val iterationStarted = System.nanoTime()
      val update = localUpdate(state)
      val computeTime = seconds(iterationStarted)
      val syncStarted = System.nanoTime()
      transport.send(update, 0)
      val reply = transport.receive(ReplyHeader + state.length, 0)
      val syncTime = seconds(syncStarted)
      stop = reply(0) == 1.0
      state = reply.drop(ReplyHeader)
      records += IterationRecord(
        iteration,
        computeTime,
        syncTime,
        barrierWait = math.min(reply(4), syncTime),
        seconds(iterationStarted),
        change = reply(2),
        objective = reply(3),
        staleness = reply(1).toInt
      )
    }
    val last = transport.broadcast(Array.emptyDoubleArray, root = 0)
    Training(last.drop(3), records.result(), last(0) == 1.0, last(1), last(2).toInt)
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
      config.mode match {
        case _: SyncMode.FedAvg => workload.averageModel(state, global)
        case _ => workload.nextState(state, global, iteration, config.maxIterations)
      }
    workload.stopRule match {
      case StopRule.StateChange =>
        val stepped = next
        Array(ParameterServer.distance(state, stepped), objective) ++ stepped
      case StopRule.ObjectiveChange =>
        val change = math.abs(previousObjective - objective)
        Array(change, objective) ++ (if (change < config.tolerance) state else next)
    }
  }

  /** The cached rows that did not fit in Spark's memory. Reading them makes every iteration slower.
    */
  private[mdspark] def cacheOnDiskMib(spark: SparkContext): Double =
    spark.getRDDStorageInfo.map(_.diskSize).sum / (1024.0 * 1024.0)

  private def seconds(since: Long): Double = (System.nanoTime() - since) / 1e9
}
