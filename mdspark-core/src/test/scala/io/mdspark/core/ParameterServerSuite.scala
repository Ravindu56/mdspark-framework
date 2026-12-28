package io.mdspark.core

import java.nio.file.{Files, Path}

import org.apache.spark.{SparkConf, SparkContext}

import io.mdspark.core.ParameterServer.Reply
import io.mdspark.sync.{Allreduce, InMemoryTransport}

class ParameterServerSuite extends munit.FunSuite {
  // The workload below does not use it, but the job asks Spark for its cached rows.
  private lazy val spark = new SparkContext(
    new SparkConf().setMaster("local[1]").setAppName("test").set("spark.ui.enabled", "false")
  )
  override def beforeAll(): Unit = { spark; () }
  override def afterAll(): Unit = spark.stop()

  /** The state and the objective are the sum of the drivers' updates. */
  private case class Sum(
      stopRule: StopRule = StopRule.StateChange,
      damped: Boolean = false,
      update: Int => Double = _ => 1.0,
      delayMs: Int => Long = _ => 0
  ) extends IterativeWorkload {
    override def name: String = "sum"
    override def metricNames: (String, String) = ("change", "objective")
    override def parameters: Seq[(String, Any)] = Nil
    override def updateLength(stateLength: Int): Int = 1
    override def features(stateLength: Int): Int = 1
    override def nextState(
        state: Array[Double],
        globalUpdate: Array[Double],
        iteration: Int,
        maxIterations: Int
    ): Array[Double] = globalUpdate.clone()
    override def objective(globalUpdate: Array[Double]): Double = globalUpdate(0)
    override def partialStep(share: Double): Double = if (damped) share else 1.0
    override def modelUpdate(
        model: Array[Double],
        first: Array[Double],
        last: Array[Double]
    ): Array[Double] = model
    override def averageModel(state: Array[Double], sum: Array[Double]): Array[Double] = sum
    override def load(spark: SparkContext, partition: Path): DriverData = new DriverData {
      private val index = partition.getFileName.toString.filter(_.isDigit).toInt
      private var round = 0
      override def rows: Long = 1
      override def initialState(seed: Long): Array[Double] = Array(0.0)
      override def localUpdate(state: Array[Double]): Array[Double] = {
        round += 1
        Thread.sleep(delayMs(index))
        Array(update(round))
      }
      override def close(): Unit = ()
    }
  }

  private def server(
      drivers: Int,
      bound: Int,
      iterations: Int = 100,
      tolerance: Double = 0,
      workload: Sum = Sum()
  ) = new ParameterServer(workload, Array(0.0), drivers, iterations, tolerance, bound)

  private def go(rank: Int, staleness: Int) = Reply(rank, stop = false, staleness)
  private def stop(rank: Int, staleness: Int) = Reply(rank, stop = true, staleness)

  test("with bound 0 the drivers continue together, after one step with all updates") {
    val s = server(3, 0)
    for (_ <- 1 to 2) {
      assertEquals(s.push(2, Array(20.0)), Nil)
      assertEquals(s.push(1, Array(1.0)), Nil)
      assertEquals(s.push(3, Array(300.0)), Seq(go(1, 0), go(2, 0), go(3, 0)))
      assertEquals(s.state.toSeq, Seq(321.0))
    }
    assertEquals(s.completedRounds, 2)
  }

  test("a fast driver goes ahead up to the bound and then waits for the slowest") {
    val s = server(2, 2)
    s.push(1, Array(1.0))
    assertEquals(s.push(2, Array(1.0)), Seq(go(1, 0), go(2, 0)))
    assertEquals(s.push(1, Array(2.0)), Seq(go(1, 0))) // one round ahead
    assertEquals(s.push(1, Array(3.0)), Seq(go(1, 0))) // two
    assertEquals(s.push(1, Array(4.0)), Nil) // three would exceed the bound
    assertEquals(s.state.toSeq, Seq(4.0)) // the update is used in the next step
    // Two steps were taken since driver 2 received its state.
    assertEquals(s.push(2, Array(10.0)), Seq(go(1, 0), go(2, 2)))
    assertEquals(s.state.toSeq, Seq(14.0))
  }

  test("a step from part of the drivers can be damped") {
    val s = server(2, 1, workload = Sum(damped = true))
    s.push(1, Array(4.0))
    s.push(2, Array(4.0))
    assertEquals(s.state.toSeq, Seq(8.0)) // all drivers: a full step
    s.push(1, Array(8.0))
    assertEquals(s.state.toSeq, Seq(10.0)) // half of the way from 8 to 12
  }

  test("drivers stop after their last round, the slow one too") {
    val s = server(2, 5, iterations = 2)
    s.push(1, Array(1.0))
    s.push(2, Array(1.0))
    assertEquals(s.push(1, Array(2.0)), Seq(stop(1, 0)))
    assert(!s.finished)
    assertEquals(s.push(2, Array(2.0)), Seq(stop(2, 1)))
    assert(s.finished)
    assert(!s.converged)
    assertEquals(s.state.toSeq, Seq(4.0))
  }

  test("convergence is checked once all drivers have finished a round") {
    for (rule <- Seq(StopRule.StateChange, StopRule.ObjectiveChange)) {
      val s = server(3, 2, tolerance = 0.5, workload = Sum(rule))
      (1 to 3).foreach(s.push(_, Array(1.0)))
      // Driver 1 repeats its update: the state stands still, but the others said nothing yet.
      s.push(1, Array(1.0))
      assert(!s.converged)
      s.push(1, Array(1.0))
      assertEquals(s.push(1, Array(1.0)), Nil) // held back by the bound
      s.push(2, Array(1.0))
      assert(!s.converged)
      // The last driver's update shows convergence, which also releases driver 1.
      assertEquals(s.push(3, Array(1.0)).map(r => (r.rank, r.stop)), Seq((1, true), (3, true)))
      assert(s.converged)
      // Driver 2 was still computing. Its update comes too late to change the model.
      assertEquals(s.push(2, Array(50.0)).map(r => (r.rank, r.stop)), Seq((2, true)))
      assertEquals(s.state.toSeq, Seq(3.0))
      assert(s.finished)
    }
  }

  private def run(bound: Int, workload: Sum, iterations: Int, tolerance: Double = 0) = {
    val out = Files.createTempDirectory("mdspark-ps")
    val input = Files.writeString(out.resolve("in.csv"), "1\n2\n3\n")
    val config = JobConfig(
      input,
      out.resolve("shared"),
      out,
      iterations,
      tolerance,
      1L,
      mode = SyncMode.ParameterServer(bound)
    )
    InMemoryTransport.run(4) { t =>
      IterativeJob.run(t, Allreduce("star", t), workload, config, () => spark)
    }
  }

  test("a slow driver delays the others only when the bound is reached") {
    val slow = Sum(update = _.toDouble, delayMs = driver => if (driver == 2) 40 else 0)
    val results = run(bound = 100, slow, iterations = 10)
    results.foreach(r => assertEquals(r.state.toSeq, Seq(30.0)))
    results.foreach(r => assertEquals(r.iterations.size, 10))
    // The first round waits for everyone. After it, the fast drivers are done before the slow one.
    def after(rank: Int) = results(rank).iterations.tail.map(_.totalTime).sum
    assert(after(1) < after(3) / 2, s"${after(1)} s and ${after(3)} s")
    assert(results(3).iterations.map(_.staleness).max > 1)

    val bounded = run(bound = 0, slow, iterations = 10)
    val waited = bounded(1).iterations.map(_.barrierWait).sum
    assert(waited > 0.2, s"$waited s")
    assertEquals(bounded(3).iterations.map(_.staleness).max, 0)
  }

  test("convergence ends the job on every rank") {
    val constant = Sum(delayMs = driver => if (driver == 0) 5 else 0)
    val results = run(bound = 2, constant, iterations = 1000, tolerance = 1e-9)
    results.foreach(r => assert(r.hasConverged))
    assert(results.head.iterations.size == 2, results.head.iterations.size)
  }
}
