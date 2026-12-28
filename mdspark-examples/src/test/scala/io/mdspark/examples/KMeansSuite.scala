package io.mdspark.examples

import java.nio.file.{Files, Path, Paths}

import scala.jdk.CollectionConverters._
import scala.util.Random

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.{SparkConf, SparkContext}

import io.mdspark.core.{IterativeJob, JobConfig, JobResult}
import io.mdspark.sync.{Allreduce, InMemoryTransport}

class KMeansSuite extends munit.FunSuite {
  // One JVM allows one SparkContext, so the in-memory drivers share it.
  private var spark: SparkContext = _
  override def beforeAll(): Unit = spark = new SparkContext(
    new SparkConf().setMaster("local[2]").setAppName("test").set("spark.ui.enabled", "false")
  )
  override def afterAll(): Unit = spark.stop()

  private val resources = Paths.get(getClass.getResource("/parity").toURI)

  private def readCsv(path: Path): Array[Double] =
    Files.readAllLines(path).asScala.flatMap(_.split(",").map(_.toDouble)).toArray

  private def run(
      input: Path,
      drivers: Int,
      topology: String = "star",
      k: Int = 3,
      iterations: Int = 10,
      initial: Option[Array[Double]] = None
  ): (JobResult, Path) = {
    val out = Files.createTempDirectory("mdspark-out")
    val config = JobConfig(input, out.resolve("shared"), out, iterations, 1e-4, 42L, initial)
    val results = InMemoryTransport.run(drivers + 1) { t =>
      IterativeJob.run(t, Allreduce(topology, t), KMeans(k), config, () => spark)
    }
    results.foreach(r => assertEquals(r.state.toSeq, results.head.state.toSeq))
    (results.head, out)
  }

  private def csv(rows: Seq[Seq[Double]], extra: String = ""): Path =
    Files.writeString(
      Files.createTempFile("points", ".csv"),
      rows.map(_.mkString(",")).mkString("", "\n", "\n") + extra
    )

  private val clusters: Seq[Seq[Double]] = {
    val random = new Random(7)
    Seq.tabulate(600)(i => Seq.fill(2)((i % 3) * 10.0 + random.nextGaussian()))
  }

  test("matches the Python prototype from the same initial centroids") {
    val expected = new ObjectMapper().readTree(resources.resolve("expected.json").toFile)
    val (result, _) = run(
      resources.resolve("points.csv"),
      drivers = 2,
      iterations = expected.get("max_iter").asInt,
      initial = Some(readCsv(resources.resolve("initial.csv")))
    )
    val centroids =
      expected.get("centroids").elements.asScala.flatMap(_.elements.asScala.map(_.asDouble))
    centroids.toSeq.zip(result.state).foreach { case (e, a) => assertEqualsDouble(a, e, 1e-9) }
    val shifts = expected.get("shifts").elements.asScala.map(_.asDouble).toSeq
    assertEquals(result.iterations.size, shifts.size)
    shifts.zip(result.iterations).foreach { case (e, a) => assertEqualsDouble(a.change, e, 1e-7) }
    assertEquals(result.converged, expected.get("converged").asBoolean)
    assertEqualsDouble(result.finalObjective, expected.get("final_wcss").asDouble, 1e-3)
  }

  test("the driver count and topology do not change the model") {
    val input = csv(clusters)
    val initial = Some(Array(1.0, 1.0, 9.0, 9.0, 21.0, 21.0))
    val reference = run(input, 1, initial = initial)._1.state
    for ((drivers, topology) <- Seq((2, "star"), (3, "star"), (3, "native"))) {
      val state = run(input, drivers, topology, initial = initial)._1.state
      state.zip(reference).foreach { case (a, e) => assertEqualsDouble(a, e, 1e-9) }
    }
  }

  test("the same seed gives the same centroids") {
    val input = csv(clusters)
    val (a, b) = (run(input, 2)._1, run(input, 2)._1)
    assertEquals(a.state.toSeq, b.state.toSeq)
    assert(a.converged)
  }

  test("bad rows are dropped and counted, and partitions are cleaned up") {
    val (result, out) = run(csv(clusters, "oops,1\n1,2,3\nNaN,1\n"), 2)
    assertEquals(result.rowsUsed, 600L)
    val manifest = new ObjectMapper().readTree(out.resolve("run_manifest.json").toFile)
    assertEquals(manifest.get("dropped_rows").asInt, 3)
    assertEquals(Files.list(out.resolve("shared/partitions")).count(), 0L)
    assertEquals(
      Files.readAllLines(out.resolve("kmeans_metrics_rank2.csv")).size,
      result.iterations.size + 1
    )
  }

  test("an empty cluster keeps its position") {
    val (result, _) =
      run(csv(clusters), 2, iterations = 1, initial = Some(Array(0.0, 0.0, 15.0, 15.0, 1e6, 1e6)))
    assertEquals(result.state.slice(4, 6).toSeq, Seq(1e6, 1e6))
  }

  test("a partition without usable rows names the file") {
    val e = intercept[IllegalArgumentException](run(csv(Seq(Seq(1.0, 2.0))), 2, k = 1))
    assert(e.getMessage.contains("partition_1.txt"), e.getMessage)
  }
}
