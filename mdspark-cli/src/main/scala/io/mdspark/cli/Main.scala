package io.mdspark.cli

import java.nio.file.{Files, Path, Paths}

import scala.jdk.CollectionConverters._

import org.apache.spark.{SparkConf, SparkContext}

import io.mdspark.core.{CoreBudget, IterativeJob, IterativeWorkload, JobConfig}
import io.mdspark.examples.KMeans
import io.mdspark.sync.{Allreduce, MpiTransport}

/** Entry point of every rank. Start it through `bin/mdspark-rank` under `mpirun`. */
object Main {
  val Usage: String =
    """Usage: mpirun -np <1 + drivers> bin/mdspark-rank run --workload kmeans --input FILE [options]
      |
      |  --workload NAME     kmeans
      |  --input FILE        dataset, readable by rank 0
      |  --k N               clusters (default 5)
      |  --max-iter N        iteration limit (default 20)
      |  --tol X             stop when the centroid shift is below X (default 1e-4)
      |  --seed N            seed for the initial centroids (default 42)
      |  --initial FILE      initial centroids as CSV, instead of k-means++
      |  --topology NAME     star (default) or native
      |  --cores N           Spark cores per driver
      |  --output DIR        result folder (default ./results)
      |  --shared DIR        storage visible to all ranks (default $MPJ_SHARED_STORAGE or ./shared_storage)
      |""".stripMargin

  final case class Options(
      workload: IterativeWorkload,
      job: JobConfig,
      topology: String,
      cores: Option[Int]
  )

  private val Known = Set(
    "workload",
    "input",
    "k",
    "max-iter",
    "tol",
    "seed",
    "initial",
    "topology",
    "cores",
    "output",
    "shared"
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
          case Seq(flag, value) if flag.startsWith("--") && Known(flag.drop(2)) =>
            flag.drop(2) -> value
          case other =>
            throw new IllegalArgumentException(s"unknown or incomplete option '${other.head}'")
        }
        .toMap
      val k = number("k", flags.getOrElse("k", "5"), _.toIntOption.filter(_ > 0))
      val workload = flags.get("workload") match {
        case Some("kmeans") => KMeans(k)
        case Some(other)    => throw new IllegalArgumentException(s"unknown workload '$other'")
        case None           => throw new IllegalArgumentException("--workload is required")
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
            maxIterations =
              number("max-iter", flags.getOrElse("max-iter", "20"), _.toIntOption.filter(_ > 0)),
            tolerance =
              number("tol", flags.getOrElse("tol", "1e-4"), _.toDoubleOption.filter(_ >= 0)),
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
