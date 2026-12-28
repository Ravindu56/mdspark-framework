package io.mdspark.core

import scala.collection.mutable

import io.mdspark.core.ParameterServer.Reply

/** The coordinator's side of the parameter server (ADR 0005), without communication.
  *
  * It keeps the latest update of every driver and steps from their sum, so each step uses every row
  * once. Some of those updates belong to an older state. The first step waits for all drivers.
  *
  * The stop rule looks at the model once per round that all drivers have finished, so that one
  * driver's small step does not look like convergence.
  */
private[core] final class ParameterServer(
    workload: IterativeWorkload,
    initialState: Array[Double],
    drivers: Int,
    maxIterations: Int,
    tolerance: Double,
    stalenessBound: Int
) {
  private val latest = new Array[Array[Double]](drivers)
  private val rounds = new Array[Int](drivers)
  private val fresh, waiting, stopped = mutable.Set.empty[Int]

  /** Steps taken, and for each driver the step that produced the state it works on. */
  private var version = 0
  private val base, staleness = new Array[Int](drivers)

  private var checkedState = initialState
  private var checkedRounds = 0

  private var currentState = initialState
  private var lastChange, lastObjective = Double.PositiveInfinity
  private var isConverged = false

  def state: Array[Double] = currentState
  def change: Double = lastChange
  def objective: Double = lastObjective
  def converged: Boolean = isConverged

  /** Rounds that every driver has finished and the server has used. */
  def completedRounds: Int = checkedRounds

  /** Whether every driver was told to stop. */
  def finished: Boolean = stopped.size == drivers

  /** Takes the update of driver `rank` (1 to N) and returns the drivers to answer now, which may
    * include others that were waiting for this one. All of them continue from `state`.
    */
  def push(rank: Int, update: Array[Double]): Seq[Reply] = {
    val driver = rank - 1
    staleness(driver) = version - base(driver)
    waiting += driver
    if (!isConverged) { // else the update comes too late
      latest(driver) = update
      rounds(driver) += 1
      fresh += driver
    }
    val slowest = rounds.min
    val ready =
      waiting.filter(d => isConverged || (slowest > 0 && rounds(d) - slowest <= stalenessBound))
    if (ready.isEmpty) Nil
    else {
      if (!isConverged) step(slowest)
      // Everyone who waits may leave once the model has converged.
      val answered = (if (isConverged) waiting else ready).toSeq.sorted
      answered.map { d =>
        waiting -= d
        base(d) = version
        val stop = isConverged || rounds(d) == maxIterations
        if (stop) stopped += d
        Reply(d + 1, stop, staleness(d))
      }
    }
  }

  private def step(slowest: Int): Unit = {
    val sum = latest(0).clone()
    latest.iterator.drop(1).foreach { update =>
      var i = 0
      while (i < sum.length) { sum(i) += update(i); i += 1 }
    }
    val check = slowest > checkedRounds
    if (check) {
      val objective = workload.objective(sum)
      if (workload.stopRule == StopRule.ObjectiveChange) {
        lastChange = math.abs(lastObjective - objective)
        isConverged = lastChange < tolerance
      }
      lastObjective = objective
    }
    if (!isConverged) {
      val target = workload.nextState(currentState, sum, slowest, maxIterations)
      val share = workload.partialStep(fresh.size.toDouble / drivers)
      val from = currentState
      currentState =
        if (share == 1.0) target
        else Array.tabulate(from.length)(i => from(i) + share * (target(i) - from(i)))
      version += 1
      fresh.clear()
    }
    if (check) {
      if (workload.stopRule == StopRule.StateChange) {
        lastChange = ParameterServer.distance(checkedState, currentState)
        isConverged = lastChange < tolerance
      }
      checkedState = currentState
      checkedRounds = slowest
    }
  }
}

private[core] object ParameterServer {

  /** @param staleness
    *   steps that the server took between sending a state to the driver and receiving its update
    */
  final case class Reply(rank: Int, stop: Boolean, staleness: Int)

  /** The Frobenius norm of `b - a`. */
  def distance(a: Array[Double], b: Array[Double]): Double =
    math.sqrt(a.indices.iterator.map(i => math.pow(b(i) - a(i), 2)).sum)
}
