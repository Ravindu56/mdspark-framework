package io.mdspark.cli

class MainSuite extends munit.FunSuite {
  private val minimal = Seq("run", "--workload", "kmeans", "--input", "in.csv")
  private def error(args: String*): String = Main.parse(args, Map.empty).swap.getOrElse("")

  test("defaults") {
    val options = Main.parse(minimal, Map("MPJ_SHARED_STORAGE" -> "/data")).toOption.get
    assertEquals(options.topology, "star")
    assertEquals(
      (options.job.maxIterations, options.job.tolerance, options.job.seed),
      (20, 1e-4, 42L)
    )
    assertEquals(options.job.sharedStorage.toString, "/data")
  }

  test("bad input is refused with the option's name") {
    assert(error("run", "--workload", "kmeans").contains("--input"))
    assert(error(minimal ++ Seq("--k", "0"): _*).contains("--k"))
    assert(error(minimal ++ Seq("--topology", "ring"): _*).contains("ring"))
    assert(error(minimal ++ Seq("--clusters", "3"): _*).contains("--clusters"))
    assert(error(minimal :+ "--k": _*).contains("--k"))
    assert(error(minimal ++ Seq("--lr", "0.1"): _*).contains("--lr"))
    assert(error("run", "--workload", "logreg", "--input", "a", "--lr", "0").contains("learning"))
  }

  test("logistic regression options") {
    val args = Seq("run", "--workload", "logreg", "--input", "in.csv")
    val options = Main.parse(args ++ Seq("--intercept", "false"), Map.empty).toOption.get
    assertEquals(options.workload.parameters.toMap[String, Any].apply("intercept"), false: Any)
    assertEquals(options.job.maxIterations, 30)
  }
}
