package io.mdspark.examples

import java.nio.file.Path

import scala.reflect.ClassTag

import org.apache.spark.SparkContext
import org.apache.spark.rdd.RDD
import org.apache.spark.storage.StorageLevel

/** The rows of one Spark partition in one row-major array, which avoids an object per row. */
private[examples] final case class Block(values: Array[Double], rows: Int)

private[examples] object Block {

  /** The cached rows of a CSV file and their column count.
    *
    * The first line fixes the column count. Lines that differ from it, or hold anything but finite
    * numbers, are dropped.
    */
  def load(spark: SparkContext, partition: Path): (RDD[Block], Int) = {
    val lines = spark.textFile(partition.toUri.toString)
    val columns = lines.take(1).headOption.map(_.split(",", -1).length).getOrElse(0)
    val blocks = lines
      .mapPartitions { it =>
        val values = Array.newBuilder[Double]
        var rows = 0
        it.foreach(line => parse(line, columns).foreach { row => values ++= row; rows += 1 })
        Iterator.single(Block(values.result(), rows))
      }
      .persist(StorageLevel.MEMORY_AND_DISK)
    (blocks, columns)
  }

  private def parse(line: String, columns: Int): Option[Array[Double]] = {
    val fields = line.split(",", -1)
    if (fields.length != columns) None
    else
      try Some(fields.map(_.trim.toDouble)).filter(_.forall(v => !v.isNaN && !v.isInfinite))
      catch { case _: NumberFormatException => None }
  }

  /** Runs `f` on each block with its index and returns the results in partition order. */
  def collect[A: ClassTag](blocks: RDD[Block])(f: (Int, Block) => A): Array[A] =
    blocks.mapPartitionsWithIndex((index, it) => it.map(f(index, _))).collect()

  /** Adds in partition order, so the result does not depend on which task finishes first. */
  def sum(parts: Array[Array[Double]]): Array[Double] = {
    val total = new Array[Double](parts.head.length)
    parts.foreach { part =>
      var i = 0
      while (i < total.length) { total(i) += part(i); i += 1 }
    }
    total
  }
}
