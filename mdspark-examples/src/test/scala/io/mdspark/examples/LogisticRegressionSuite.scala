package io.mdspark.examples

import java.nio.file.{Files, Path, Paths}

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}

import io.mdspark.core.{IterativeJob, JobConfig, JobResult}
import io.mdspark.sync.{Allreduce, InMemoryTransport}

class LogisticRegressionSuite extends SparkSuite {
  private val resources = Paths.get(getClass.getResource("/parity/logreg").toURI)
  private val points = resources.resolve("points.csv")

  private def run(
      workload: LogisticRegression,
      drivers: Int = 2,
      input: Path = points,
      iterations: Int = 15,
      tolerance: Double = 1e-9,
      topology: String = "star"
  ): JobResult = {
    val out = Files.createTempDirectory("mdspark-out")
    val config = JobConfig(input, out.resolve("shared"), out, iterations, tolerance, 42L)
    val results = InMemoryTransport.run(drivers + 1) { t =>
      IterativeJob.run(t, Allreduce(topology, t), workload, config, () => spark)
    }
    results.foreach(r => assertEquals(r.state.toSeq, results.head.state.toSeq))
    results.head
  }

  private def numbers(node: JsonNode): Seq[Double] = node.elements.asScala.map(_.asDouble).toSeq
  private def assertClose(actual: Seq[Double], expected: Seq[Double], delta: Double): Unit = {
    assertEquals(actual.size, expected.size)
    actual.zip(expected).foreach { case (a, e) => assertEqualsDouble(a, e, delta) }
  }

  test("matches the Python prototype, with and without early stopping") {
    val cases = new ObjectMapper().readTree(resources.resolve("expected.json").toFile).get("cases")
    assertEquals(cases.elements.asScala.map(_.get("converged").asBoolean).toSet, Set(true, false))
    cases.elements.asScala.foreach { expected =>
      val workload =
        LogisticRegression(expected.get("lr").asDouble, expected.get("reg").asDouble, false)
      val result = run(
        workload,
        iterations = expected.get("max_iter").asInt,
        tolerance = expected.get("tol").asDouble
      )
      assertClose(result.state.toSeq, numbers(expected.get("final_state")), 1e-9)
      assertEquals(result.converged, expected.get("converged").asBoolean)
      // The prototype records the loss after each step, this framework the loss before it.
      val losses = result.iterations.map(_.objective).tail
      val epochs = expected.get("epochs_run").asInt
      assertEquals(result.iterations.size, if (result.converged) epochs + 1 else epochs)
      assertClose(losses, numbers(expected.get("losses")).take(losses.size), 1e-6)
    }
  }

  test("unequal partitions and the topology do not change the model") {
    val lines = Files.readAllLines(points).asScala.take(101).asJava
    val input = Files.write(Files.createTempFile("odd", ".csv"), lines)
    val workload = LogisticRegression(0.5)
    val reference = run(workload, 1, input).state.toSeq
    for ((drivers, topology) <- (2, "star") +: Allreduce.Topologies.map((3, _)))
      assertClose(run(workload, drivers, input, topology = topology).state.toSeq, reference, 1e-12)
  }

  test("the intercept lowers the loss and is zero when switched off") {
    val (on, off) = (run(LogisticRegression(0.5)), run(LogisticRegression(0.5, intercept = false)))
    assert(on.finalObjective < off.finalObjective)
    assertEquals(off.state.last, 0.0)
  }

  test("labels other than 0 and 1 are refused") {
    val input = Files.writeString(Files.createTempFile("labels", ".csv"), "1,0\n2,1\n3,2\n4,1\n")
    val e = intercept[IllegalArgumentException](run(LogisticRegression(), input = input))
    assert(e.getMessage.contains("labels"), e.getMessage)
  }

  test("partitions with different column counts are refused") {
    val input =
      Files.writeString(Files.createTempFile("columns", ".csv"), "1,1,0\n2,1\n3,1,1\n4,0\n")
    val e = intercept[IllegalArgumentException](run(LogisticRegression(), input = input))
    assert(e.getMessage.contains("columns"), e.getMessage)
  }
}
