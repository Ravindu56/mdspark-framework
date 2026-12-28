package io.mdspark.examples

import java.nio.file.Path

import org.apache.spark.SparkContext
import org.apache.spark.rdd.RDD

private[examples] object Lines {
  private val TasksPerCore = 2

  /** The lines of a driver's file, with enough Spark partitions for all its cores.
    *
    * Without a number, Spark makes at least 2 partitions, of at most 32 MiB on a local disk. A file
    * of 100 MB then has 3 tasks, so 2 cores are used unevenly and most of 8 cores stay idle.
    */
  def read(spark: SparkContext, file: Path): RDD[String] =
    spark.textFile(file.toUri.toString, TasksPerCore * spark.defaultParallelism)
}
