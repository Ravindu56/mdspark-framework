package io.mdspark.cli

import java.nio.file.{Files, Path, Paths}

import scala.jdk.CollectionConverters._

import org.apache.spark.{SparkConf, SparkContext}

import io.mdspark.core._
import io.mdspark.examples.{KMeans, LogisticRegression, WordCount}
import io.mdspark.sync.{Allreduce, MpiTransport}

/** Entry point of every rank. Start it through `bin/mdspark-rank` under `mpirun`. */
object Main {
  val Usage: String =
    """Usage: mpirun -np <1 + drivers> bin/mdspark-rank run --workload NAME --input FILE [options]
      |
      |  --workload NAME     kmeans, logreg or wordcount
      |  --input FILE        dataset, readable by rank 0: CSV, or text for wordcount;
      |                      for logreg the last column is the 0/1 label
      |  --cores N           Spark cores per driver
      |  --output DIR        result folder (default ./results)
      |  --shared DIR        storage visible to all ranks (default $MPJ_SHARED_STORAGE or ./shared_storage)
      |
      |kmeans and logreg:
      |  --max-iter N        iteration limit (default: kmeans 20, logreg 30)
      |  --tol X             stop when the centroid shift or the loss change is below X (default 1e-4)
      |  --topology NAME     star (default), ring, tree or native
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

  sealed trait Job
  final case class Iterative(workload: IterativeWorkload, config: JobConfig, topology: String)
      extends Job
  final case class Batch(workload: BatchWorkload, config: BatchConfig) extends Job

  final case class Options(job: Job, cores: Option[Int])

  private val Common = Set("workload", "input", "cores", "output", "shared")
  private val Training = Set("max-iter", "tol", "topology")
  private val Specific = Map(
    "kmeans" -> (Training ++ Set("k", "seed", "initial")),
    "logreg" -> (Training ++ Set("lr", "reg", "intercept")),
    "wordcount" -> Set.empty[String]
  )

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
      val input = Paths.get(
        flags.getOrElse("input", throw new IllegalArgumentException("--input is required"))
      )
      val shared = Paths.get(
        flags.get("shared").orElse(env.get("MPJ_SHARED_STORAGE")).getOrElse("./shared_storage")
      )
      val output = Paths.get(flags.getOrElse("output", "./results"))

      def iterative(workload: IterativeWorkload, defaultIterations: String): Job = {
        val topology = flags.getOrElse("topology", "star")
        if (!Allreduce.Topologies.contains(topology))
          throw new IllegalArgumentException(s"--topology: '$topology' is not available")
        val config = JobConfig(
          input,
          shared,
          output,
          maxIterations = number(
            "max-iter",
            flags.getOrElse("max-iter", defaultIterations),
            _.toIntOption.filter(_ > 0)
          ),
          tolerance = decimal("tol", "1e-4"),
          seed = number("seed", flags.getOrElse("seed", "42"), _.toLongOption),
          initialState = flags.get("initial").map(path => readCentroids(Paths.get(path), k))
        )
        Iterative(workload, config, topology)
      }

      val job = name match {
        case "kmeans" => iterative(KMeans(k), "20")
        case "logreg" =>
          val intercept =
            number("intercept", flags.getOrElse("intercept", "true"), _.toBooleanOption)
          iterative(
            LogisticRegression(decimal("lr", "0.01"), decimal("reg", "0.01"), intercept),
            "30"
          )
        case _ => Batch(WordCount, BatchConfig(input, shared, output))
      }
      val cores = flags.get("cores").map(text => number("cores", text, _.toIntOption.filter(_ > 0)))
      Right(Options(job, cores))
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
      val spark = () => sparkContext(transport.rank, transport.size - 1, options.cores)
      val summary = options.job match {
        case Iterative(workload, config, topology) =>
          val sync = Allreduce(topology, transport)
          val r = IterativeJob.run(transport, sync, workload, config, spark)
          s"rows=${r.rowsUsed} iterations=${r.iterations.size} converged=${r.converged} " +
            s"objective=${r.finalObjective} time=${"%.2f".format(r.totalTime)}s"
        case Batch(workload, config) =>
          val r = BatchJob.run(transport, workload, config, spark)
          s"keys=${r.sums.size} total=${r.sums.valuesIterator.sum} " +
            s"time=${"%.2f".format(r.totalTime)}s"
      }
      if (transport.rank == 0) println(summary)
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
