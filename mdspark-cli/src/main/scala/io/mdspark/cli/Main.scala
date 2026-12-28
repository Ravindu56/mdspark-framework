package io.mdspark.cli

import java.lang.management.ManagementFactory
import java.net.InetAddress
import java.nio.file.{Files, Path, Paths}
import java.util.Locale

import scala.jdk.CollectionConverters._

import org.apache.spark.{SparkConf, SparkContext}

import io.mdspark.core._
import io.mdspark.examples.{KMeans, LogisticRegression, WordCount}
import io.mdspark.metrics._
import io.mdspark.sync.{Allreduce, AllreduceBench, InMemoryTransport, MpiTransport}

/** Entry point of every rank. Start it through `bin/mdspark-rank` under `mpirun`. */
object Main {
  val Usage: String =
    """Usage: mpirun -np <1 + drivers> bin/mdspark-rank run --workload NAME --input FILE [options]
      |       mpirun -np <ranks> bin/mdspark-rank bench [--values N] [--rounds N]
      |
      |       bin/mdspark-rank allocate --workload NAME --input FILE --drivers N --cores N [options]
      |
      |bench checks and times every Allreduce topology (default: 1000000 values, 20 rounds).
      |
      |run:
      |  --workload NAME     kmeans, logreg or wordcount
      |  --input FILE        dataset, readable by rank 0: CSV, or text for wordcount;
      |                      for logreg the last column is the 0/1 label
      |  --cores N           Spark cores per driver
      |  --output DIR        result folder (default ./results)
      |  --shared DIR        storage visible to all ranks (default $MPJ_SHARED_STORAGE or ./shared_storage)
      |  --experiment ID     experiment that the run record names
      |  --repetition N      repetition in the experiment (default 0)
      |  --pilot BOOL        a pilot is not a sample (default false)
      |  --engine NAME       mdspark (default), or spark for the baseline: one Spark driver on rank 0
      |                      and an executor on each other rank, without cross-driver options
      |  --allocation FILE   output of `allocate`, for the run record; readable by rank 0
      |
      |kmeans and logreg:
      |  --max-iter N        iteration limit (default: kmeans 20, logreg 30)
      |  --tol X             stop when the centroid shift or the loss change is below X (default 1e-4)
      |  --sync NAME         allreduce (default): drivers share every step
      |                      fedavg: drivers train alone, then average their models
      |  --local-steps N     fedavg only: steps between two averages (default 5);
      |                      --max-iter then counts the averages
      |                      parameter-server: drivers do not wait for each other
      |                      none: drivers train alone, and their models are averaged at the end
      |  --staleness-bound N parameter-server only: rounds that a driver may be ahead of the
      |                      slowest one (default 1); 0 gives the same model as allreduce
      |  --topology NAME     star (default), ring, tree or native; for allreduce and fedavg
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
      |
      |allocate runs without mpirun, before the drivers exist. It prints the limits of each driver as
      |JSON, and ends with 3 if the drivers do not fit on their nodes. It takes the options of the
      |run, and:
      |  --drivers N         drivers of the job
      |  --mode NAME         predicted (default) or static
      |  --predictor URL     predictor service; needed for predicted
      |  --fallback-cpu X, --fallback-memory-mib N
      |                      limits in static mode, and when there is no usable prediction
      |  --node-cpus X, --node-memory-mib N, --drivers-per-node N
      |                      room for drivers on the smallest node, and the most drivers on one
      |""".stripMargin

  sealed trait Job
  final case class Iterative(workload: IterativeWorkload, config: JobConfig, topology: String)
      extends Job
  final case class Batch(workload: BatchWorkload, config: BatchConfig) extends Job

  final case class Bench(values: Int, rounds: Int) extends Job

  final case class Options(
      job: Job,
      cores: Option[Int],
      experiment: Option[Experiment] = None,
      allocation: Option[Path] = None,
      engine: String = "mdspark"
  )

  private val Common = Set(
    "workload",
    "input",
    "cores",
    "output",
    "shared",
    "experiment",
    "repetition",
    "pilot",
    "allocation",
    "engine"
  )
  private val Training =
    Set("max-iter", "tol", "topology", "sync", "local-steps", "staleness-bound")
  private val Specific = Map(
    "kmeans" -> (Training ++ Set("k", "seed", "initial")),
    "logreg" -> (Training ++ Set("lr", "reg", "intercept")),
    "wordcount" -> Set.empty[String]
  )

  def parse(args: Seq[String], env: Map[String, String]): Either[String, Options] = {
    def number[A](name: String, text: String, convert: String => Option[A]): A =
      convert(text).getOrElse(throw new IllegalArgumentException(s"--$name: '$text' is not valid"))
    try {
      if (!args.headOption.exists(Set("run", "bench")))
        throw new IllegalArgumentException("expected the command 'run' or 'bench'")
      val flags = args.tail
        .grouped(2)
        .map {
          case Seq(flag, value) if flag.startsWith("--") => flag.drop(2) -> value
          case other                                     =>
            throw new IllegalArgumentException(s"incomplete option '${other.head}'")
        }
        .toMap
      if (args.head == "bench") {
        flags.keys.find(flag => flag != "values" && flag != "rounds").foreach { flag =>
          throw new IllegalArgumentException(s"unknown option '--$flag' for bench")
        }
        def count(name: String, default: String): Int =
          number(name, flags.getOrElse(name, default), _.toIntOption.filter(_ > 0))
        return Right(Options(Bench(count("values", "1000000"), count("rounds", "20")), None))
      }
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
      val engine = flags.getOrElse("engine", "mdspark")
      if (!Set("mdspark", "spark")(engine))
        throw new IllegalArgumentException(s"--engine: '$engine' is not available")
      if (engine == "spark")
        Seq("sync", "topology", "local-steps", "staleness-bound").filter(flags.contains).foreach {
          flag => throw new IllegalArgumentException(s"--$flag does not apply to --engine spark")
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
        val mode = syncMode(flags)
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
          initialState = flags.get("initial").map(path => readCentroids(Paths.get(path), k)),
          mode = mode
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
      val repetition =
        number("repetition", flags.getOrElse("repetition", "0"), _.toIntOption.filter(_ >= 0))
      val pilot = number("pilot", flags.getOrElse("pilot", "false"), _.toBooleanOption)
      if (
        !flags.contains("experiment") && (flags.contains("repetition") || flags.contains("pilot"))
      )
        throw new IllegalArgumentException("--repetition and --pilot need --experiment")
      val experiment = flags.get("experiment").map(Experiment(_, repetition, pilot))
      Right(Options(job, cores, experiment, flags.get("allocation").map(Paths.get(_)), engine))
    } catch { case e: IllegalArgumentException => Left(e.getMessage) }
  }

  private def syncMode(flags: Map[String, String]): SyncMode = {
    val name = flags.getOrElse("sync", "allreduce")
    def refuse(message: String) = throw new IllegalArgumentException(message)
    def count(flag: String, default: Int): Int = flags.get(flag).fold(default) { text =>
      text.toIntOption.getOrElse(refuse(s"--$flag: '$text' is not valid"))
    }
    Seq("local-steps" -> "fedavg", "staleness-bound" -> "parameter-server").foreach {
      case (flag, mode) =>
        if (flags.contains(flag) && name != mode) refuse(s"--$flag needs --sync $mode")
    }
    if (flags.contains("topology") && Set("parameter-server", "none")(name))
      refuse(s"--topology does not apply to --sync $name")
    name match {
      case "allreduce"        => SyncMode.Allreduce
      case "none"             => SyncMode.Independent
      case "fedavg"           => SyncMode.FedAvg(count("local-steps", 5))
      case "parameter-server" =>
        SyncMode.ParameterServer(count("staleness-bound", 1))
      case other => refuse(s"--sync: '$other' is not available")
    }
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

  private def coreBudget(rank: Int, drivers: Int, cores: Option[Int]): CoreBudget = {
    val visible = Runtime.getRuntime.availableProcessors()
    val budget = CoreBudget.resolve(sys.env, cores, visible, drivers)
    println(s"[rank $rank] cores=${budget.cores} (${budget.source}) heap=${heapMib}m")
    if (visible < budget.cores)
      println(
        s"[rank $rank] WARNING: only $visible CPU(s) are visible, below the budget of ${budget.cores}. " +
          "Pass --bind-to none to mpirun."
      )
    budget
  }

  private def heapMib: Long = Runtime.getRuntime.maxMemory() >> 20

  private def sparkContext(rank: Int, cores: Int): SparkContext = {
    val context = new SparkContext(
      new SparkConf()
        .setMaster(s"local[$cores]")
        .setAppName(s"mdspark-driver-$rank")
        .set("spark.ui.enabled", "false")
    )
    context.setLogLevel("ERROR")
    context
  }

  private def env(name: String): Option[String] = sys.env.get(name).filter(_.nonEmpty)

  private def plan(
      job: Job,
      experiment: Option[Experiment],
      allocation: AllocationSource,
      engine: String,
      mpi: String
  ): RunPlan = {
    def uri(input: Path): String = input.toAbsolutePath.normalize.toUri.toString
    val (workload, params, input, mode, topology) = job match {
      case Iterative(w, c, t) =>
        val limits =
          Seq("maxIter" -> c.maxIterations, "tol" -> c.tolerance, "seed" -> c.seed)
        val shared = engine == "mdspark" // ordinary Spark has nothing to synchronise
        val mode = Some(c.mode).filter(_ => shared)
        (w.name, w.parameters ++ limits, c.input, mode, Some(t))
      case Batch(w, c) => (w.name, w.parameters, c.input, None, None)
      case _: Bench    => throw new IllegalArgumentException("a benchmark has no run record")
    }
    val versions = Versions(
      framework = Option(getClass.getPackage.getImplementationVersion).getOrElse("unknown"),
      commit = env("MDSPARK_GIT_COMMIT").getOrElse("unknown"),
      predictor = env("MDSPARK_PREDICTOR_VERSION"),
      deploy = env("MDSPARK_DEPLOY_VERSION"),
      spark = org.apache.spark.SPARK_VERSION,
      java = Runtime.version().toString,
      mpi
    )
    RunPlan(
      RunReport.newRunId(),
      versions,
      experiment,
      workload,
      params,
      uri(input),
      mode.fold("none")(_.strategy),
      topology.filter(_ =>
        mode.exists {
          case SyncMode.Allreduce | _: SyncMode.FedAvg => true
          case _                                       => false
        }
      ),
      mode.collect { case SyncMode.FedAvg(steps) => steps },
      mode.collect { case SyncMode.ParameterServer(bound) => bound },
      allocation,
      engine
    )
  }

  /** Runs the job on this rank and writes its run record. */
  private def runJob(options: Options, transport: MpiTransport, output: Path): String = {
    val report = new RunReport(
      transport,
      output,
      plan(
        options.job,
        options.experiment,
        // Only the coordinator writes the record, and the drivers may not see the file.
        options.allocation
          .filter(_ => transport.rank == 0)
          .fold(AllocationSource())(AllocateCommand.readSource),
        options.engine,
        transport.library
      ),
      ManagementFactory.getRuntimeMXBean.getStartTime,
      env("MDSPARK_PENDING_RECORD").map(Paths.get(_))
    )
    try {
      val drivers = transport.size - 1
      // Outside a container, the same files would describe the whole machine.
      val cgroup =
        if (env("MDSPARK_IN_CONTAINER").contains("1")) Cgroup.ofContainer() else None
      lazy val budget = coreBudget(transport.rank, drivers, options.cores)
      if (transport.rank > 0) report.startSampling(cgroup)
      def setup = RankSetup(
        env("MDSPARK_NODE").getOrElse(InetAddress.getLocalHost.getHostName),
        budget.cores,
        heapMib,
        Limits(
          env("MDSPARK_REQUESTED_CPU").map(_.toDouble),
          env("MDSPARK_REQUESTED_MEMORY_MIB").map(_.toLong)
        ),
        cgroup
      )
      val spark = () => sparkContext(transport.rank, budget.cores)
      if (options.engine == "spark")
        return runBaseline(options.job, transport, report, budget.cores, setup)
      options.job match {
        case Iterative(workload, config, topology) =>
          val sync = Allreduce(topology, transport)
          val r = IterativeJob.run(transport, sync, workload, config, spark)
          report.succeed(r, setup)
          s"rows=${r.totalRows} iterations=${r.iterationsRun} converged=${r.hasConverged} " +
            s"objective=${r.objective} time=${"%.2f".format(r.totalTime)}s"
        case Batch(workload, config) =>
          val r = BatchJob.run(transport, workload, config, spark)
          report.succeed(r, setup)
          s"keys=${r.sums.size} total=${r.sums.valuesIterator.sum} " +
            s"time=${"%.2f".format(r.totalTime)}s"
        case _: Bench => throw new IllegalArgumentException("not a job")
      }
    } catch {
      case e: Throwable =>
        report.fail(e.toString)
        throw e
    }
  }

  /** Ordinary Spark. The job itself runs on rank 0, between two threads that take the places of the
    * coordinator and a single driver. So it uses the same code and writes the same files.
    */
  private def runBaseline(
      job: Job,
      transport: MpiTransport,
      report: RunReport,
      cores: => Int,
      setup: => RankSetup
  ): String =
    if (transport.rank > 0) {
      SparkCluster.host(transport, cores)
      val measured =
        transport.broadcast(Array.emptyDoubleArray, root = 0).map(v => Option(v).filterNot(_.isNaN))
      report.succeed(ExecutorRun(loadTimeMs = measured(0), cacheOnDiskMib = measured(1)), setup)
      ""
    } else {
      val peer = env("MDSPARK_DRIVER_HOSTS").map(_.split(",").head)
      val results: Seq[FinishedRun] = SparkCluster.drive(transport, peer) { spark =>
        InMemoryTransport.run(2) { local =>
          job match {
            case Iterative(workload, config, _) =>
              IterativeJob.run(local, Allreduce("star", local), workload, config, spark)
            case Batch(workload, config) => BatchJob.run(local, workload, config, spark)
            case _: Bench                => throw new IllegalArgumentException("not a job")
          }
        }
      }
      val (coordinator, driver) = (results(0), results(1))
      val executors = transport.size - 1
      transport.broadcast(
        Array(
          driver.loadTimeMs.getOrElse(Double.NaN),
          driver.cacheOnDiskMib.fold(Double.NaN)(_ / executors)
        ),
        root = 0
      )
      report.succeed(coordinator, setup)
      s"executors=$executors iterations=${coordinator.iterationsRun} " +
        s"objective=${coordinator.finalObjective.getOrElse("none")} " +
        s"processing=${"%.2f".format(coordinator.processingTime)}s"
    }

  /** What the rank of an executor adds to the run record. Only the Spark driver sees iterations. */
  private final case class ExecutorRun(
      loadTimeMs: Option[Double],
      cacheOnDiskMib: Option[Double]
  ) extends FinishedRun {
    override def dataset: Option[Partitions] = None
    override def rowsUsed: Option[Long] = None
    override def features: Option[Int] = None
    override def localRows: Option[Long] = None
    override def stateBytes: Option[Long] = None
    override def readyAtMs: Long = 0
    override def finishedAtMs: Long = 0
    override def processingTime: Double = 0
    override def converged: Option[Boolean] = None
    override def iterationsRun: Int = 0
    override def finalObjective: Option[Double] = None
    override def records: Seq[IterationRecord] = Nil
  }

  def main(args: Array[String]): Unit = args match {
    // For docker/entrypoint.sh, after rank 0 was killed.
    case Array("record-failure", pending) => RunRecord.recordPending(Paths.get(pending))
    case Array("allocate", _*)            => sys.exit(AllocateCommand.run(args.toSeq.tail))
    case _                                => runRank(args)
  }

  private def runRank(args: Array[String]): Unit = {
    val options = parse(args.toSeq, sys.env) match {
      case Right(value)  => value
      case Left(message) =>
        if (sys.env.getOrElse("OMPI_COMM_WORLD_RANK", "0") == "0")
          Console.err.println(s"mdspark: $message\n\n$Usage")
        sys.exit(2)
    }
    val transport = new MpiTransport
    try {
      val summary = options.job match {
        case Bench(values, rounds) =>
          AllreduceBench
            .run(transport, values, rounds)
            .map(r =>
              "%-7s ranks=%d values=%d median=%.3fms sum=exact"
                .formatLocal(Locale.ROOT, r.topology, transport.size, r.values, r.medianMs)
            )
            .mkString("\n")
        case job: Iterative => runJob(options, transport, job.config.output)
        case job: Batch     => runJob(options, transport, job.config.output)
      }
      if (transport.rank == 0) println(summary)
      transport.close()
      // The launcher does not trust the exit code of mpirun alone (docker/entrypoint.sh).
      if (transport.rank == 0)
        env("MDSPARK_SUCCESS_FILE").foreach(file => Files.writeString(Paths.get(file), ""))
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
