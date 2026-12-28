package io.mdspark.api

/** Combines the drivers' updates of one iteration into the global update. */
trait SyncStrategy {
  def name: String

  /** The sum of all drivers' updates, on every rank. The coordinator passes zeros. */
  def sync(update: Array[Double]): Array[Double]
}
