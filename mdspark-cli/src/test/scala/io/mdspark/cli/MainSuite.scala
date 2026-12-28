package io.mdspark.cli

import io.mdspark.core.SyncMode
import io.mdspark.metrics.Experiment

class MainSuite extends munit.FunSuite {
  private val minimal = Seq("run", "--workload", "kmeans", "--input", "in.csv")
  private def error(args: String*): String = Main.parse(args, Map.empty).swap.getOrElse("")

  private def iterative(args: Seq[String], env: Map[String, String] = Map.empty): Main.Iterative =
    Main.parse(args, env).toOption.get.job.asInstanceOf[Main.Iterative]

  test("defaults") {
    val options = iterative(minimal, Map("MPJ_SHARED_STORAGE" -> "/data"))
    assertEquals(options.topology, "star")
    assertEquals(
      (options.config.maxIterations, options.config.tolerance, options.config.seed),
      (20, 1e-4, 42L)
    )
    assertEquals(options.config.sharedStorage.toString, "/data")
  }

  test("bad input is refused with the option's name") {
    assert(error("run", "--workload", "kmeans").contains("--input"))
    assert(error(minimal ++ Seq("--k", "0"): _*).contains("--k"))
    assert(error(minimal ++ Seq("--topology", "mesh"): _*).contains("mesh"))
    assert(error(minimal ++ Seq("--clusters", "3"): _*).contains("--clusters"))
    assert(error(minimal :+ "--k": _*).contains("--k"))
    assert(error(minimal ++ Seq("--lr", "0.1"): _*).contains("--lr"))
    assert(error("run", "--workload", "logreg", "--input", "a", "--lr", "0").contains("learning"))
  }

  test("FedAvg options") {
    assertEquals(iterative(minimal).config.mode, SyncMode.Allreduce)
    val fedAvg = minimal ++ Seq("--sync", "fedavg")
    assertEquals(iterative(fedAvg).config.mode, SyncMode.FedAvg(5))
    assertEquals(iterative(fedAvg ++ Seq("--local-steps", "2")).config.mode, SyncMode.FedAvg(2))
    assert(error(fedAvg ++ Seq("--local-steps", "0"): _*).contains("local step"))
    assert(error(minimal ++ Seq("--local-steps", "2"): _*).contains("--sync fedavg"))
    assert(error(minimal ++ Seq("--sync", "gossip"): _*).contains("gossip"))
  }

  test("parameter server options") {
    val server = minimal ++ Seq("--sync", "parameter-server")
    assertEquals(iterative(server).config.mode, SyncMode.ParameterServer(1))
    val bound = server :+ "--staleness-bound"
    assertEquals(iterative(bound :+ "0").config.mode, SyncMode.ParameterServer(0))
    assert(error(bound :+ "-1": _*).contains("staleness"))
    assert(error(server ++ Seq("--topology", "ring"): _*).contains("--topology"))
    assert(error(minimal ++ Seq("--staleness-bound", "1"): _*).contains("--sync parameter-server"))
  }

  test("training without synchronisation takes no topology") {
    val none = minimal ++ Seq("--sync", "none")
    assertEquals(iterative(none).config.mode, SyncMode.Independent)
    assert(error(none ++ Seq("--topology", "star"): _*).contains("--topology"))
  }

  test("the Spark baseline takes no cross-driver options") {
    val spark = minimal ++ Seq("--engine", "spark")
    assertEquals(Main.parse(spark, Map.empty).toOption.get.engine, "spark")
    assertEquals(Main.parse(minimal, Map.empty).toOption.get.engine, "mdspark")
    assert(error(spark ++ Seq("--sync", "fedavg"): _*).contains("--sync"))
    assert(error(spark ++ Seq("--topology", "star"): _*).contains("--topology"))
    assert(error(minimal ++ Seq("--engine", "flink"): _*).contains("flink"))
  }

  test("logistic regression options") {
    val args = Seq("run", "--workload", "logreg", "--input", "in.csv")
    val options = iterative(args ++ Seq("--intercept", "false"))
    assertEquals(options.workload.parameters.toMap[String, Any].apply("intercept"), false: Any)
    assertEquals(options.config.maxIterations, 30)
  }

  test("word count takes no training options") {
    val args = Seq("run", "--workload", "wordcount", "--input", "in.txt")
    val job = Main.parse(args ++ Seq("--output", "out"), Map.empty).toOption.get.job
    assertEquals(job.asInstanceOf[Main.Batch].config.output.toString, "out")
    assert(error(args ++ Seq("--topology", "star"): _*).contains("--topology"))
  }

  test("bench options") {
    assertEquals(
      Main.parse(Seq("bench", "--values", "8"), Map.empty).map(_.job),
      Right(Main.Bench(8, 20))
    )
    assert(error("bench", "--input", "a").contains("--input"))
    assert(error("bench", "--rounds", "0").contains("--rounds"))
  }

  test("experiment options") {
    val args = minimal ++ Seq("--repetition", "2")
    assert(error(args: _*).contains("--experiment"))
    val options = Main.parse(args ++ Seq("--experiment", "E1"), Map.empty).toOption.get
    assertEquals(options.experiment, Some(Experiment("E1", 2, pilot = false)))
  }
}
