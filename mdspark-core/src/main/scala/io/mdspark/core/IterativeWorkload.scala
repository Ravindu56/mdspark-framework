package io.mdspark.core

import java.nio.file.Path

import org.apache.spark.SparkContext

/** One driver's share of the data, loaded and cached. */
trait DriverData extends AutoCloseable {
  def rows: Long

  /** Sums over this partition that the drivers must share before training, such as those for a
    * global mean. Every driver returns the same length. Empty if there is nothing to share.
    */
  def statistics: Array[Double] = Array.emptyDoubleArray

  /** Receives the statistics summed over all drivers. Called once, before `initialState`. */
  def prepare(globalStatistics: Array[Double]): Unit = ()

  /** A first global state. Only one driver is asked for it. */
  def initialState(seed: Long): Array[Double]

  /** This partition's additive contribution at `state`. */
  def localUpdate(state: Array[Double]): Array[Double]
}

/** What must fall below the tolerance for training to stop. */
sealed trait StopRule
object StopRule {

  /** The Frobenius norm of the last step. */
  case object StateChange extends StopRule

  /** The difference between the objectives of two consecutive states. An update carries the
    * objective of the state it was computed at, so one more iteration is needed to see it. That
    * iteration takes no step.
    */
  case object ObjectiveChange extends StopRule
}

/** An iterative algorithm whose global step needs only the sum of the drivers' updates (ADR 0002).
  *
  * State and updates are flat arrays, so every transport and strategy works for every workload.
  * Everything except `load` is pure and also runs on the coordinator, which has no Spark session.
  */
trait IterativeWorkload {
  def name: String
  def stopRule: StopRule

  /** Names of the change and objective columns in the metrics file. */
  def metricNames: (String, String)

  /** Named as in the job specification (contract C2). */
  def parameters: Seq[(String, Any)]

  def load(spark: SparkContext, partition: Path): DriverData
  def updateLength(stateLength: Int): Int

  /** Feature columns of the data behind a state of this length. */
  def features(stateLength: Int): Int

  /** The state after `iteration`, which counts from 1 to `maxIterations`. */
  def nextState(
      state: Array[Double],
      globalUpdate: Array[Double],
      iteration: Int,
      maxIterations: Int
  ): Array[Double]

  /** Objective, over all rows, of the state the update was computed at. */
  def objective(globalUpdate: Array[Double]): Double

  /** For the parameter server: how far to go towards `nextState`, from 0 to 1, when only `share` of
    * the drivers sent a new update since the last step. Must be 1 if `share` is 1.
    */
  def partialStep(share: Double): Double

  /** For FedAvg: a model that a driver trained on its own rows, as an additive update.
    *
    * The result has the layout of an update, so `objective` can read the sum over all drivers. Each
    * value of the model is multiplied by its weight in the average.
    *
    * @param first
    *   the driver's update at the global state, where its local steps began. It gives the
    *   objective.
    * @param last
    *   the driver's update that led to `model`. It gives the weights.
    */
  def modelUpdate(model: Array[Double], first: Array[Double], last: Array[Double]): Array[Double]

  /** For FedAvg: the weighted average, from the sum of all model updates. `state` is the global
    * state before the local steps.
    */
  def averageModel(state: Array[Double], globalModelUpdate: Array[Double]): Array[Double]
}
