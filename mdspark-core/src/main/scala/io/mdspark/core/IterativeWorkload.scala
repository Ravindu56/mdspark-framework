package io.mdspark.core

import java.nio.file.Path

import org.apache.spark.SparkContext

/** One driver's share of the data, loaded and cached. */
trait DriverData extends AutoCloseable {
  def rows: Long

  /** A first global state chosen from this partition. Only one driver is asked for it. */
  def initialState(seed: Long): Array[Double]

  /** This partition's additive contribution at `state`. */
  def localUpdate(state: Array[Double]): Array[Double]
}

/** An iterative algorithm whose global step needs only the sum of the drivers' updates.
  *
  * State and updates are flat arrays, so every transport and strategy works for every workload.
  * Everything except `load` is pure and also runs on the coordinator, which has no Spark session.
  */
trait IterativeWorkload {
  def name: String
  def load(spark: SparkContext, partition: Path): DriverData
  def updateLength(stateLength: Int): Int
  def nextState(state: Array[Double], globalUpdate: Array[Double]): Array[Double]

  /** Objective, over all rows, of the state the update was computed at. */
  def objective(globalUpdate: Array[Double]): Double

  /** Size of the step from `previous` to `next`; training stops when it is below the tolerance. */
  def change(previous: Array[Double], next: Array[Double]): Double
  def parameters: Seq[(String, Any)]
}
