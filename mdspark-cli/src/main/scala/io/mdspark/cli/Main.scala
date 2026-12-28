package io.mdspark.cli

import java.nio.file.{Files, Path, Paths}

import scala.jdk.CollectionConverters._

import org.apache.spark.{SparkConf, SparkContext}

import io.mdspark.core.{CoreBudget, IterativeJob, IterativeWorkload, JobConfig}
import io.mdspark.examples.{KMeans, LogisticRegression}
import io.mdspark.sync.{Allreduce, MpiTransport}

/** Entry point of every rank. Start it through `bin/mdspark-rank` under `mpirun`. */
object Main {
  val Usage: String =
    """Usage: mpirun -np <1 + drivers> bin/mdspark-rank run --workload NAME --input FILE [options]
      |
      |  --workload NAME     kmeans or logreg
      |  --input FILE        CSV dataset, readable by rank 0; for logreg the last column is the 0/1 label
      |  --max-iter N        iteration limit (default: kmeans 20, logreg 30)
      |  --tol X             stop when the centroid shift or the loss change is below X (default 1e-4)
      |  --topology NAME     star (default) or native
      |  --cores N           Spark cores per driver
      |  --output DIR        result folder (default ./results)
      |  --shared DIR        storage visible to all ranks (default $MPJ_SHARED_STORAGE or ./shared_storage)
      |
      |kmeans only:
      |  --k N               clusters (default 5)
      |  --seed N            seed for the initial centroids (default 42)
      |  --initial FILE      initial centroids as CSV, instead of k-means++
      |
      |logreg only:
      |  --lr X              initial learning rate (default 0.01)
      |  --reg X             L2 regularisation (default 0.01)
      |  --intercept BOOL    fit an intercept (default true)
      |""".stripMargin

  final case class Options(
      workload: IterativeWorkload,
      job: JobConfig,
      topology: String,
      cores: Option[Int]
  )

  private val Common =
    Set("workload", "input", "max-iter", "tol", "topology", "cores", "output", "shared")
  private val Specific =
    Map("kmeans" -> Set("k", "seed", "initial"), "logreg" -> Set("lr", "reg", "intercept"))

  def parse(args: Seq[String], env: Map[String, String]): Either[String, Options] = {
    def number[A](name: String, text: String, convert: String => Option[A]): A =
      convert(text).getOrElse(throw new IllegalArgumentException(s"--$name: '$text' is not valid"))
    try {
      if (args.headOption != Some("run"))
        throw new IllegalArgumentException("expected the command 'run'")
      val flags = args.tail
        .grouped(2)
        .map {
          case Seq(flag, value) if flag.startsWith("--") => flag.drop(2) -> value
          case other                                     =>
            throw new IllegalArgumentException(s"incomplete option '${other.head}'")
        }
        .toMap
      val k = number("k", flags.getOrElse("k", "5"), _.toIntOption.filter(_ > 0))
      def decimal(name: String, default: String): Double =
        number(name, flags.getOrElse(name, default), _.toDoubleOption.filter(_ >= 0))
      val name = flags.getOrElse(
        "workload",
        throw new IllegalArgumentException("--workload is required")
      )
      val specific = Specific.getOrElse(
        name,
        throw new IllegalArgumentException(s"unknown workload '$name'")
      )
      flags.keys.find(flag => !Common(flag) && !specific(flag)).foreach { flag =>
        throw new IllegalArgumentException(s"unknown option '--$flag' for $name")
      }
      val (workload, defaultIterations) =
        if (name == "kmeans") (KMeans(k), "20")
        else {
          val intercept =
            number("intercept", flags.getOrElse("intercept", "true"), _.toBooleanOption)
          (LogisticRegression(decimal("lr", "0.01"), decimal("reg", "0.01"), intercept), "30")
        }
      val topology = flags.getOrElse("topology", "star")
      if (!Allreduce.Topologies.contains(topology))
        throw new IllegalArgumentException(s"--topology: '$topology' is not available")
      val shared =
        flags.get("shared").orElse(env.get("MPJ_SHARED_STORAGE")).getOrElse("./shared_storage")
      Right(
        Options(
          workload,
          JobConfig(
            input = Paths.get(
              flags.getOrElse("input", throw new IllegalArgumentException("--input is required"))
            ),
            sharedStorage = Paths.get(shared),
            output = Paths.get(flags.getOrElse("output", "./results")),
            maxIterations = number(
              "max-iter",
              flags.getOrElse("max-iter", defaultIterations),
              _.toIntOption.filter(_ > 0)
            ),
            tolerance = decimal("tol", "1e-4"),
            seed = number("seed", flags.getOrElse("seed", "42"), _.toLongOption),
            initialState = flags.get("initial").map(path => readCentroids(Paths.get(path), k))
          ),
          topology,
          flags.get("cores").map(text => number("cores", text, _.toIntOption.filter(_ > 0)))
        )
      )
    } catch { case e: IllegalArgumentException => Left(e.getMessage) }
  }

  private def readCentroids(path: Path, k: Int): Array[Double] = {
    if (!Files.exists(path)) throw new IllegalArgumentException(s"--initial: $path does not exist")
    val rows = Files
      .readAllLines(path)
      .asScala
      .filter(_.trim.nonEmpty)
      .map(_.split(",").map(_.trim.toDouble))
    if (rows.size != k || rows.map(_.length).distinct.size != 1)
      throw new IllegalArgumentException(s"--initial: $path must hold $k rows of equal length")
    rows.toArray.flatten
  }

  private def sparkContext(rank: Int, drivers: Int, cores: Option[Int]): SparkContext = {
    val visible = Runtime.getRuntime.availableProcessors()
    val budget = CoreBudget.resolve(sys.env, cores, visible, drivers)
    val heap = Runtime.getRuntime.maxMemory() >> 20
    println(s"[rank $rank] cores=${budget.cores} (${budget.source}) heap=${heap}m")
    if (visible < budget.cores)
      println(
        s"[rank $rank] WARNING: only $visible CPU(s) are visible, below the budget of ${budget.cores}. " +
          "Pass --bind-to none to mpirun."
      )
    val context = new SparkContext(
      new SparkConf()
        .setMaster(s"local[${budget.cores}]")
        .setAppName(s"mdspark-driver-$rank")
        .set("spark.ui.enabled", "false")
    )
    context.setLogLevel("ERROR")
    context
  }

  def main(args: Array[String]): Unit = {
    val options = parse(args.toSeq, sys.env) match {
      case Right(value)  => value
      case Left(message) =>
        if (sys.env.getOrElse("OMPI_COMM_WORLD_RANK", "0") == "0")
          Console.err.println(s"mdspark: $message\n\n$Usage")
        sys.exit(2)
    }
    val transport = new MpiTransport
    try {
      val result = IterativeJob.run(
        transport,
        Allreduce(options.topology, transport),
        options.workload,
        options.job,
        () => sparkContext(transport.rank, transport.size - 1, options.cores)
      )
      if (transport.rank == 0)
        println(
          s"rows=${result.rowsUsed} iterations=${result.iterations.size} converged=${result.converged} " +
            s"objective=${result.finalObjective} time=${"%.2f".format(result.totalTime)}s"
        )
      transport.close()
    } catch {
      case e: Throwable =>
        Console.err.println(s"[rank ${transport.rank}] failed; aborting the job")
        e.printStackTrace()
        Console.err.flush()
        transport.abort(1)
        Runtime.getRuntime.halt(1)
    }
    sys.exit(0)
  }
}
