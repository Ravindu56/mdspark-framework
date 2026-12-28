package io.mdspark.cli

import java.nio.file.{Files, Path}

import com.fasterxml.jackson.databind.ObjectMapper

import io.mdspark.allocator.{Allocator, DriverSize, Node, Prediction}
import io.mdspark.metrics.AllocationSource

class AllocateCommandSuite extends munit.FunSuite {
  private val file =
    Files.writeString(Files.createTempFile("rows", ".csv"), "1,2,0\n3,4,1\n\n5,6,0")
  private val size = Seq("--fallback-cpu", "2", "--fallback-memory-mib", "3072")
  private def args(workload: String, more: String*): Seq[String] =
    Seq("--workload", workload, "--input", file.toString, "--drivers", "4", "--cores", "2") ++
      size ++ more
  private def request(args: Seq[String]) = AllocateCommand.parse(args).toOption.get
  private def error(args: Seq[String]) = AllocateCommand.parse(args).swap.getOrElse("")
  private val static = Seq("--mode", "static")

  test("the profile describes the whole dataset and the planned drivers") {
    val logreg = AllocateCommand.profile(request(args("logreg", static: _*)))
    assertEquals((logreg.rows, logreg.features, logreg.datasetBytes), (3L, 2, 18L))
    assertEquals((logreg.drivers, logreg.coresPerDriver, logreg.iterations), (4, 2, 30))
    assertEquals((logreg.clusters, logreg.syncStrategy), (None, "allreduce"))
    val kmeans = AllocateCommand.profile(
      request(args("kmeans", static ++ Seq("--k", "3", "--sync", "none"): _*))
    )
    assertEquals((kmeans.features, kmeans.clusters, kmeans.syncStrategy), (3, Some(3), "none"))
    val fedAvg = Seq("--sync", "fedavg", "--local-steps", "5", "--max-iter", "4")
    val averaged = AllocateCommand.profile(request(args("logreg", static ++ fedAvg: _*)))
    assertEquals((averaged.iterations, averaged.syncStrategy), (20, "fedavg"))
    val words = AllocateCommand.profile(request(args("wordcount", static: _*)))
    assertEquals((words.features, words.iterations, words.syncStrategy), (0, 1, "none"))
  }

  test("options") {
    val node = Seq("--node-cpus", "8", "--node-memory-mib", "9000", "--drivers-per-node", "2")
    val all = request(args("kmeans", node ++ Seq("--predictor", "http://predictor:8000"): _*))
    assertEquals(all.fallback, DriverSize(2, 3072))
    assertEquals(all.node, Some(Node(8, 9000, 2)))
    assertEquals(all.predictor.get.getHost, "predictor")
    assert(error(args("kmeans")).contains("--predictor"))
    assert(error(args("kmeans", "--predictor", "predictor:8000")).contains("--predictor"))
    assert(error(args("kmeans", static ++ node.take(2): _*)).contains("--node-memory-mib"))
    assert(error(args("kmeans", static ++ Seq("--lr", "1"): _*)).contains("--lr"))
    assert(
      error(args("kmeans", static: _*).map(a => if (a == "3072") "512" else a)).contains("1024")
    )
    assert(error(args("kmeans", static: _*).filterNot(Set("--cores", "2"))).nonEmpty)
  }

  test("a job that does not fit has its own exit code") {
    val node = Seq("--node-cpus", "8", "--node-memory-mib", "4096", "--drivers-per-node", "2")
    assertEquals(AllocateCommand.run(args("kmeans", static ++ node: _*)), 3)
  }

  test("the output goes into the run record") {
    def readBack(json: String): AllocationSource =
      AllocateCommand.readSource(
        Files.writeString(Files.createTempFile("allocation", ".json"), json)
      )
    assertEquals(readBack(Allocator.static(DriverSize(2, 2048)).toJson), AllocationSource())
    val answer = """{"model_version":"m","status":"unsupported","reasons":["no data"]}"""
    val fallback = Allocator.predicted(Right(Prediction.parse(answer)), DriverSize(2, 2048))
    assertEquals(
      readBack(fallback.toJson),
      AllocationSource(
        "predicted",
        "fallback",
        Some("unsupported: no data"),
        Some(new ObjectMapper().readTree(answer))
      )
    )
    intercept[IllegalArgumentException](readBack("{}"))
    intercept[java.io.IOException](AllocateCommand.readSource(Path.of("missing.json")))
  }
}
