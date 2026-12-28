package io.mdspark.core

import java.nio.file.Path

import org.apache.spark.SparkContext

/** A one-pass job whose result is a sum per key, such as a word count.
  *
  * As with an iterative workload, the drivers' results only need to be added. The answer is
  * therefore the same as on one driver, however the lines are divided.
  */
trait BatchWorkload {
  def name: String
  def parameters: Seq[(String, Any)] = Nil

  /** This partition's sum per key. Each key appears once and has no tab or line break. */
  def localSums(spark: SparkContext, partition: Path): Array[(String, Long)]
}
