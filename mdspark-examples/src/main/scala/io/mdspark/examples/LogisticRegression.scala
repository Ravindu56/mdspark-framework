package io.mdspark.examples

import java.nio.file.Path

import org.apache.spark.SparkContext
import org.apache.spark.rdd.RDD
import org.apache.spark.storage.StorageLevel

import io.mdspark.core.{DriverData, IterativeWorkload, StopRule}

/** Binary logistic regression by full-batch gradient descent. The last CSV column is the label.
  *
  * The state holds the weights (d) and the intercept (1), for features standardised with the global
  * mean and standard deviation (MDS-WKL-020). The update holds the gradient sum (d + 1), the
  * log-loss sum (1) and the row count (1). The intercept is not regularised.
  *
  * Without an intercept, and with equal partitions, the steps equal those of the prototype's
  * Allreduce mode.
  */
final case class LogisticRegression(
    learningRate: Double = 0.01,
    regularisation: Double = 0.01,
    intercept: Boolean = true
) extends IterativeWorkload {
  require(learningRate > 0, s"the learning rate must be positive, got $learningRate")
  require(regularisation >= 0, s"the regularisation must not be negative, got $regularisation")

  override def name: String = "logreg"
  override def stopRule: StopRule = StopRule.ObjectiveChange
  override def metricNames: (String, String) = ("loss_change", "global_loss")
  override def parameters: Seq[(String, Any)] =
    Seq(
      "learningRate" -> learningRate,
      "regularisation" -> regularisation,
      "intercept" -> intercept
    )
  override def updateLength(stateLength: Int): Int = stateLength + 2
  override def features(stateLength: Int): Int = stateLength - 1
  override def load(spark: SparkContext, partition: Path): DriverData =
    LogisticRegressionData.load(spark, partition)

  override def nextState(
      state: Array[Double],
      globalUpdate: Array[Double],
      iteration: Int,
      maxIterations: Int
  ): Array[Double] = {
    val rows = globalUpdate.last
    val rate = LogisticRegression.cosineRate(iteration - 1, maxIterations, learningRate)
    val bias = state.length - 1
    Array.tabulate(state.length) { i =>
      val gradient = globalUpdate(i) / rows
      if (i < bias) state(i) - rate * (gradient + regularisation * state(i))
      else if (intercept) state(i) - rate * gradient
      else 0.0
    }
  }

  /** Mean log-loss, without the regularisation term. */
  override def objective(globalUpdate: Array[Double]): Double =
    globalUpdate(globalUpdate.length - 2) / globalUpdate.last

  /** When the drivers' updates arrive one by one, the steps of a round add up to one learning rate.
    */
  override def partialStep(share: Double): Double = share

  /** Every weight counts with the driver's row count. */
  override def modelUpdate(
      model: Array[Double],
      first: Array[Double],
      last: Array[Double]
  ): Array[Double] = model.map(_ * first.last) ++ first.takeRight(2)

  override def averageModel(
      state: Array[Double],
      globalModelUpdate: Array[Double]
  ): Array[Double] = Array.tabulate(state.length)(globalModelUpdate(_) / globalModelUpdate.last)
}

object LogisticRegression {
  private val MinRate = 1e-4

  /** Cosine decay from `maxRate` at step 0 (MDS-WKL-021). */
  private[examples] def cosineRate(step: Int, steps: Int, maxRate: Double): Double =
    if (steps <= 1) maxRate
    else MinRate + 0.5 * (maxRate - MinRate) * (1 + math.cos(math.Pi * step / steps))
}

/** `d` counts the features. Each row of a block holds them and then the label. */
private[examples] final class LogisticRegressionData(raw: RDD[Block], d: Int, val rows: Long)
    extends DriverData {
  private var scaled: RDD[Block] = raw

  /** Per feature the sum (d) and the sum of squares (d), then the row count. */
  override def statistics: Array[Double] = {
    val features = d
    val sums = Block.sum(Block.collect(raw) { (_, block) =>
      val out = new Array[Double](2 * features)
      var i = 0
      while (i < block.values.length) {
        val column = i % (features + 1)
        if (column < features) {
          val v = block.values(i)
          out(column) += v
          out(features + column) += v * v
        }
        i += 1
      }
      out
    })
    sums :+ rows.toDouble
  }

  override def prepare(globalStatistics: Array[Double]): Unit = {
    val features = d
    val n = globalStatistics.last
    val mean = Array.tabulate(features)(i => globalStatistics(i) / n)
    val deviation = Array.tabulate(features) { i =>
      val s = math.sqrt(math.max(0.0, globalStatistics(features + i) / n - mean(i) * mean(i)))
      if (s < 1e-8) 1.0 else s // a constant column
    }
    scaled = raw
      .map { block =>
        val values = Array.tabulate(block.values.length) { i =>
          val column = i % (features + 1)
          if (column < features) (block.values(i) - mean(column)) / deviation(column)
          else block.values(i)
        }
        Block(values, block.rows)
      }
      .persist(StorageLevel.MEMORY_AND_DISK)
    scaled.count()
    raw.unpersist(blocking = false)
    ()
  }

  override def initialState(seed: Long): Array[Double] = new Array[Double](d + 1)

  override def localUpdate(state: Array[Double]): Array[Double] = {
    require(state.length == d + 1, s"state has ${state.length} values, expected ${d + 1}")
    val features = d
    Block.sum(Block.collect(scaled) { (_, block) =>
      LogisticRegressionData.accumulate(block, state, features)
    })
  }

  override def close(): Unit = {
    raw.unpersist(blocking = false)
    scaled.unpersist(blocking = false)
    ()
  }
}

private[examples] object LogisticRegressionData {
  private val Epsilon = 1e-15

  def load(spark: SparkContext, partition: Path): DriverData = {
    val (blocks, columns) = Block.load(spark, partition)
    // Rows and rows with another label than 0 or 1, per block.
    val counts = Block.collect(blocks) { (_, block) =>
      val badLabels = (0 until block.rows).count { row =>
        val label = block.values(row * columns + columns - 1)
        label != 0.0 && label != 1.0
      }
      (block.rows.toLong, badLabels.toLong)
    }
    val rows = counts.map(_._1).sum
    if (rows == 0) throw new IllegalArgumentException(s"$partition has no usable rows")
    if (columns < 2)
      throw new IllegalArgumentException(s"$partition needs at least one feature and a label")
    if (counts.exists(_._2 > 0))
      throw new IllegalArgumentException(s"$partition has labels other than 0 and 1")
    new LogisticRegressionData(blocks, columns - 1, rows)
  }

  def accumulate(block: Block, state: Array[Double], d: Int): Array[Double] = {
    val out = new Array[Double](d + 3)
    val values = block.values
    var row = 0
    while (row < block.rows) {
      val offset = row * (d + 1)
      var score = state(d)
      var j = 0
      while (j < d) { score += values(offset + j) * state(j); j += 1 }
      val label = values(offset + d)
      val p = 1.0 / (1.0 + math.exp(-score))
      val error = p - label
      j = 0
      while (j < d) { out(j) += values(offset + j) * error; j += 1 }
      out(d) += error
      val bounded = math.min(math.max(p, Epsilon), 1.0 - Epsilon)
      out(d + 1) -= label * math.log(bounded) + (1.0 - label) * math.log(1.0 - bounded)
      row += 1
    }
    out(d + 2) = block.rows.toDouble
    out
  }
}
