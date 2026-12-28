package io.mdspark.examples

import java.nio.file.Path

import scala.reflect.ClassTag
import scala.util.Random

import org.apache.spark.SparkContext
import org.apache.spark.rdd.RDD
import org.apache.spark.storage.StorageLevel

import io.mdspark.core.{DriverData, IterativeWorkload}

/** Lloyd's K-Means. The state is the k x d centroid matrix, row by row. The update holds the
  * coordinate sums (k x d), the point counts (k) and the within-cluster sum of squares (1).
  *
  * An empty cluster keeps its position.
  */
final case class KMeans(k: Int) extends IterativeWorkload {
  require(k > 0, s"k must be positive, got $k")

  override def name: String = "kmeans"
  override def parameters: Seq[(String, Any)] = Seq("k" -> k)
  override def updateLength(stateLength: Int): Int = stateLength + k + 1
  override def load(spark: SparkContext, partition: Path): DriverData =
    KMeansData.load(spark, partition, k)

  override def nextState(state: Array[Double], globalUpdate: Array[Double]): Array[Double] = {
    val d = state.length / k
    Array.tabulate(state.length) { i =>
      val count = globalUpdate(state.length + i / d)
      if (count > 0) globalUpdate(i) / count else state(i)
    }
  }

  override def objective(globalUpdate: Array[Double]): Double = globalUpdate.last

  /** Frobenius norm of the step between consecutive centroid sets (MDS-WKL-012). */
  override def change(previous: Array[Double], next: Array[Double]): Double =
    math.sqrt(previous.indices.iterator.map(i => math.pow(next(i) - previous(i), 2)).sum)
}

/** The points of one Spark partition in one row-major array, which avoids an object per point. */
private[examples] final case class Block(values: Array[Double], rows: Int)

private[examples] final class KMeansData(blocks: RDD[Block], d: Int, k: Int) extends DriverData {
  override val rows: Long = blocks.map(_.rows.toLong).collect().sum

  override def initialState(seed: Long): Array[Double] = {
    val wanted = math.max(10 * k, 200)
    val dimensions = d
    // Uniform sample of each block; the driver then thins it to the wanted size.
    val sample = KMeansData.collect(blocks) { (index, block) =>
      val random = new Random(seed + 31L * index)
      random
        .shuffle((0 until block.rows).toVector)
        .take(wanted)
        .map(row => block.values.slice(row * dimensions, (row + 1) * dimensions))
        .toArray
    }
    val random = new Random(seed)
    KMeansData.plusPlus(random.shuffle(sample.flatten.toVector).take(wanted), k, random)
  }

  override def localUpdate(state: Array[Double]): Array[Double] = {
    require(state.length == k * d, s"state has ${state.length} values, expected $k x $d")
    val (clusters, dimensions) = (k, d)
    val parts = KMeansData.collect(blocks) { (_, block) =>
      KMeansData.accumulate(block, state, clusters, dimensions)
    }
    // Added in partition order, so the result does not depend on which task finishes first.
    val total = new Array[Double](state.length + k + 1)
    parts.foreach { part =>
      var i = 0
      while (i < total.length) { total(i) += part(i); i += 1 }
    }
    total
  }

  override def close(): Unit = { blocks.unpersist(blocking = false); () }
}

private[examples] object KMeansData {
  def load(spark: SparkContext, partition: Path, k: Int): DriverData = {
    val lines = spark.textFile(partition.toUri.toString)
    // The first line fixes the column count; lines that differ are dropped.
    val d = lines.take(1).headOption.map(_.split(",", -1).length).getOrElse(0)
    val blocks = lines
      .mapPartitions { it =>
        val values = Array.newBuilder[Double]
        var rows = 0
        it.foreach(line => parse(line, d).foreach { point => values ++= point; rows += 1 })
        Iterator.single(Block(values.result(), rows))
      }
      .persist(StorageLevel.MEMORY_AND_DISK)
    val data = new KMeansData(blocks, d, k)
    if (data.rows == 0) throw new IllegalArgumentException(s"$partition has no usable rows")
    data
  }

  /** The point on this line, or None if it is not `d` finite numbers. */
  def parse(line: String, d: Int): Option[Array[Double]] = {
    val fields = line.split(",", -1)
    if (fields.length != d) None
    else
      try Some(fields.map(_.trim.toDouble)).filter(_.forall(v => !v.isNaN && !v.isInfinite))
      catch { case _: NumberFormatException => None }
  }

  /** Runs `f` on each block with its index and returns the results in partition order. */
  def collect[A: ClassTag](blocks: RDD[Block])(f: (Int, Block) => A): Array[A] =
    blocks.mapPartitionsWithIndex((index, it) => it.map(f(index, _))).collect()

  def accumulate(block: Block, centroids: Array[Double], k: Int, d: Int): Array[Double] = {
    val out = new Array[Double](k * d + k + 1)
    val points = block.values
    var row = 0
    while (row < block.rows) {
      val offset = row * d
      var best = 0
      var bestDistance = Double.PositiveInfinity
      var c = 0
      while (c < k) {
        var distance = 0.0
        var j = 0
        while (j < d) {
          val difference = points(offset + j) - centroids(c * d + j)
          distance += difference * difference
          j += 1
        }
        if (distance < bestDistance) { bestDistance = distance; best = c }
        c += 1
      }
      var j = 0
      while (j < d) { out(best * d + j) += points(offset + j); j += 1 }
      out(k * d + best) += 1
      out(k * d + k) += bestDistance
      row += 1
    }
    out
  }

  /** k-means++ on an in-memory sample. */
  def plusPlus(sample: Vector[Array[Double]], k: Int, random: Random): Array[Double] = {
    require(sample.nonEmpty, "cannot choose centroids from an empty sample")
    def squared(a: Array[Double], b: Array[Double]): Double =
      a.indices.iterator.map(i => (a(i) - b(i)) * (a(i) - b(i))).sum
    val chosen = Vector.newBuilder[Array[Double]]
    var last = sample(random.nextInt(sample.size))
    chosen += last
    val nearest = Array.fill(sample.size)(Double.PositiveInfinity)
    (1 until k).foreach { _ =>
      sample.indices.foreach(i => nearest(i) = math.min(nearest(i), squared(sample(i), last)))
      val total = nearest.sum
      last =
        if (total > 0) {
          var remaining = random.nextDouble() * total
          val index = nearest.indexWhere { distance => remaining -= distance; remaining < 0 }
          sample(if (index >= 0) index else nearest.lastIndexWhere(_ > 0))
        } else sample(random.nextInt(sample.size)) // every sampled point is already a centroid
      chosen += last
    }
    chosen.result().toArray.flatten
  }
}
