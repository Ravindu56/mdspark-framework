package io.mdspark.examples

import java.nio.file.{Files, Path, Paths}

import scala.jdk.CollectionConverters._
import scala.util.Random

import com.fasterxml.jackson.databind.ObjectMapper

import io.mdspark.core.{IterativeJob, JobConfig, JobResult, SyncMode}
import io.mdspark.sync.{Allreduce, InMemoryTransport}

class KMeansSuite extends SparkSuite {
  private val resources = Paths.get(getClass.getResource("/parity/kmeans").toURI)

  private def readCsv(path: Path): Array[Double] =
    Files.readAllLines(path).asScala.flatMap(_.split(",").map(_.toDouble)).toArray

  private def run(
      input: Path,
      drivers: Int,
      topology: String = "star",
      k: Int = 3,
      iterations: Int = 10,
      initial: Option[Array[Double]] = None,
      mode: SyncMode = SyncMode.Allreduce,
      tolerance: Double = 1e-4
  ): (JobResult, Path) = {
    val out = Files.createTempDirectory("mdspark-out")
    val config =
      JobConfig(input, out.resolve("shared"), out, iterations, tolerance, 42L, initial, mode)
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
    val centroids = expected.get("final_state").elements.asScala.map(_.asDouble).toSeq
    centroids.zip(result.state).foreach { case (e, a) => assertEqualsDouble(a, e, 1e-9) }
    val shifts = expected.get("shifts").elements.asScala.map(_.asDouble).toSeq
    assertEquals(result.iterations.size, shifts.size)
    shifts.zip(result.iterations).foreach { case (e, a) => assertEqualsDouble(a.change, e, 1e-7) }
    assertEquals(result.hasConverged, expected.get("converged").asBoolean)
    assertEqualsDouble(result.objective, expected.get("final_wcss").asDouble, 1e-3)
  }

  test("the driver count and topology do not change the model") {
    val input = csv(clusters)
    val initial = Some(Array(1.0, 1.0, 9.0, 9.0, 21.0, 21.0))
    val reference = run(input, 1, initial = initial)._1.state
    for ((drivers, topology) <- (2, "star") +: Allreduce.Topologies.map((3, _))) {
      val state = run(input, drivers, topology, initial = initial)._1.state
      state.zip(reference).foreach { case (a, e) => assertEqualsDouble(a, e, 1e-9) }
    }
  }

  test("FedAvg matches the reference in bin/fedavg-reference.py in every topology") {
    val expected =
      new ObjectMapper().readTree(resources.resolve("expected-fedavg.json").toFile)
    for (topology <- Allreduce.Topologies) {
      val (result, _) = run(
        resources.resolve("points.csv"),
        expected.get("drivers").asInt,
        topology,
        iterations = expected.get("rounds").asInt,
        initial = Some(readCsv(resources.resolve("initial.csv"))),
        mode = SyncMode.FedAvg(expected.get("local_steps").asInt),
        tolerance = 0
      )
      val state = expected.get("final_state").elements.asScala.map(_.asDouble).toSeq
      assertEquals(result.state.length, state.size)
      state.zip(result.state).foreach { case (e, a) => assertEqualsDouble(a, e, 1e-9) }
      val objectives = expected.get("objectives").elements.asScala.map(_.asDouble).toSeq
      assertEquals(result.iterations.size, objectives.size)
      objectives.zip(result.iterations).foreach { case (e, a) =>
        assertEqualsDouble(a.objective, e, 1e-6)
      }
    }
  }

  test("FedAvg with one local step equals Allreduce, also for uneven partitions") {
    val input = csv(clusters.tail) // 599 rows for 3 drivers
    val initial = Some(Array(1.0, 1.0, 9.0, 9.0, 1e6, 1e6)) // one empty cluster
    val reference = run(input, 3, initial = initial)._1
    val fedAvg = run(input, 3, initial = initial, mode = SyncMode.FedAvg(1))._1
    assertEquals(fedAvg.iterations.size, reference.iterations.size)
    fedAvg.state.zip(reference.state).foreach { case (a, e) => assertEqualsDouble(a, e, 1e-9) }
  }

  test("FedAvg on one driver takes the same steps as Allreduce, in fewer rounds") {
    val input = csv(clusters)
    val initial = Some(Array(1.0, 1.0, 9.0, 9.0, 11.0, 11.0))
    val reference = run(input, 1, iterations = 6, initial = initial, tolerance = 0)._1.state
    val (result, out) = run(
      input,
      1,
      iterations = 2,
      initial = initial,
      mode = SyncMode.FedAvg(3),
      tolerance = 0
    )
    result.state.zip(reference).foreach { case (a, e) => assertEqualsDouble(a, e, 1e-9) }
    val manifest = new ObjectMapper().readTree(out.resolve("run_manifest.json").toFile)
    assertEquals(manifest.get("sync_mode").asText, "fedavg-star")
    assertEquals(manifest.at("/params/local_steps").asInt, 3)
  }

  test("a driver without points in a cluster does not pull its centroid") {
    // Rows go to the drivers in turn: driver 1 holds 0, 1 and 2, driver 2 holds 0, 101 and 103.
    val input = csv(Seq(0.0, 0.0, 1.0, 101.0, 2.0, 103.0).map(Seq(_)))
    val initial = Some(Array(0.0, 100.0))
    val (result, _) =
      run(input, 2, k = 2, iterations = 1, initial = initial, mode = SyncMode.FedAvg(3))
    assertEquals(result.state.toSeq, Seq(0.75, 102.0))
  }

  test("the parameter server with bound 0 equals Allreduce") {
    val input = csv(clusters.tail)
    val initial = Some(Array(1.0, 1.0, 9.0, 9.0, 11.0, 11.0))
    val reference = run(input, 3, initial = initial)._1
    val (result, out) = run(input, 3, initial = initial, mode = SyncMode.ParameterServer(0))
    assertEquals(result.state.toSeq, reference.state.toSeq)
    assertEquals(result.iterations.size, reference.iterations.size)
    assertEquals(result.hasConverged, reference.hasConverged)
    val manifest = new ObjectMapper().readTree(out.resolve("run_manifest.json").toFile)
    assertEquals(manifest.get("sync_mode").asText, "parameter-server")
    assertEquals(manifest.at("/params/staleness_bound").asInt, 0)
  }

  test("the parameter server finds the same clusters when drivers do not wait") {
    val input = csv(clusters)
    val initial = Some(Array(1.0, 1.0, 9.0, 9.0, 21.0, 21.0))
    val reference = run(input, 1, initial = initial)._1.state
    val result = run(input, 3, initial = initial, mode = SyncMode.ParameterServer(3))._1
    assert(result.hasConverged)
    result.state.zip(reference).foreach { case (a, e) => assertEqualsDouble(a, e, 1e-9) }
  }

  test("drivers without synchronisation average their models once") {
    // Driver 1 holds 0, 1 and 2, driver 2 holds 0, 101 and 103, as in the FedAvg test.
    val input = csv(Seq(0.0, 0.0, 1.0, 101.0, 2.0, 103.0).map(Seq(_)))
    val initial = Some(Array(0.0, 100.0))
    val (result, out) = run(input, 2, k = 2, initial = initial, mode = SyncMode.Independent)
    assertEquals(result.state.toSeq, Seq(0.75, 102.0))
    assert(result.hasConverged)
    assertEquals(result.iterationsRun, 2)
    val manifest = new ObjectMapper().readTree(out.resolve("run_manifest.json").toFile)
    assertEquals(manifest.get("sync_mode").asText, "none")
    assertEquals(manifest.get("iterations_run").asInt, 2)
  }

  test("the same seed gives the same centroids") {
    val input = csv(clusters)
    val (a, b) = (run(input, 2)._1, run(input, 2)._1)
    assertEquals(a.state.toSeq, b.state.toSeq)
    assert(a.hasConverged)
  }

  test("bad rows are dropped and counted, and partitions are cleaned up") {
    val (result, out) = run(csv(clusters, "oops,1\n1,2,3\nNaN,1\n"), 2)
    assertEquals(result.totalRows, 600L)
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
