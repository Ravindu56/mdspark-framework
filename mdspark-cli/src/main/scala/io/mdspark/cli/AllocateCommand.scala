package io.mdspark.cli

import java.net.URI
import java.nio.charset.StandardCharsets.ISO_8859_1
import java.nio.file.{Files, Path}

import scala.util.Using

import com.fasterxml.jackson.databind.ObjectMapper

import io.mdspark.allocator._
import io.mdspark.core.SyncMode
import io.mdspark.examples.{KMeans, LogisticRegression}
import io.mdspark.metrics.AllocationSource

/** `allocate`: chooses the limits of the drivers before their containers exist. */
object AllocateCommand {
  val DoesNotFit = 3

  private val Own = Set(
    "drivers",
    "mode",
    "predictor",
    "fallback-cpu",
    "fallback-memory-mib",
    "node-cpus",
    "node-memory-mib",
    "drivers-per-node"
  )
  private val NodeOptions = Seq("node-cpus", "node-memory-mib", "drivers-per-node")

  /** @param predictor None in static mode */
  final case class Request(
      job: Main.Job,
      drivers: Int,
      cores: Int,
      predictor: Option[URI],
      fallback: DriverSize,
      node: Option[Node]
  )

  /** `args` without the word `allocate`. */
  def parse(args: Seq[String]): Either[String, Request] = {
    val (own, forRun) = args.grouped(2).toSeq.partition(pair => Own(pair.head.stripPrefix("--")))
    Main.parse("run" +: forRun.flatten, Map.empty).flatMap { options =>
      try {
        val flags = own.map {
          case Seq(flag, value) => flag.stripPrefix("--") -> value
          case other => throw new IllegalArgumentException(s"incomplete option '${other.head}'")
        }.toMap
        def positive[A](name: String, convert: String => Option[A])(implicit n: Numeric[A]): A = {
          val text =
            flags.getOrElse(name, throw new IllegalArgumentException(s"--$name is required"))
          convert(text)
            .filter(n.gt(_, n.zero))
            .getOrElse(throw new IllegalArgumentException(s"--$name: '$text' is not valid"))
        }
        val predictor = flags.getOrElse("mode", "predicted") match {
          case "static"    => None
          case "predicted" =>
            val text = flags.getOrElse(
              "predictor",
              throw new IllegalArgumentException("--predictor is required, or --mode static")
            )
            if (!text.matches("https?://[^/\\s]+/?"))
              throw new IllegalArgumentException(s"--predictor: '$text' is not valid")
            Some(URI.create(text))
          case other => throw new IllegalArgumentException(s"--mode: '$other' is not available")
        }
        val node = Option.when(NodeOptions.exists(flags.contains))(
          Node(
            positive("node-cpus", _.toDoubleOption),
            positive("node-memory-mib", _.toLongOption),
            positive("drivers-per-node", _.toIntOption)
          )
        )
        Right(
          Request(
            options.job,
            positive("drivers", _.toIntOption),
            options.cores.getOrElse(throw new IllegalArgumentException("--cores is required")),
            predictor,
            DriverSize(
              positive("fallback-cpu", _.toDoubleOption),
              positive("fallback-memory-mib", _.toLongOption)
            ),
            node
          )
        )
      } catch { case e: IllegalArgumentException => Left(e.getMessage) }
    }
  }

  /** Prints the allocation and returns the exit code. */
  def run(args: Seq[String]): Int = parse(args) match {
    case Left(message) =>
      Console.err.println(s"mdspark: $message\n\n${Main.Usage}")
      2
    case Right(request) =>
      val allocation = request.predictor match {
        case None          => Allocator.static(request.fallback)
        case Some(service) =>
          Allocator.predicted(
            new PredictorClient(service).predict(profile(request)),
            request.fallback
          )
      }
      allocation.reason.foreach(why => Console.err.println(s"mdspark: static size used: $why"))
      request.node.flatMap(Allocator.shortfall(allocation.size, _)) match {
        case Some(message) =>
          Console.err.println(s"mdspark: $message")
          DoesNotFit
        case None =>
          println(allocation.toJson)
          0
      }
  }

  /** Reads the whole input, because the predictor wants its number of rows. */
  private[cli] def profile(request: Request): WorkloadProfile = {
    val (algorithm, input, iterations, clusters, sync) = request.job match {
      case Main.Iterative(workload, config, _) =>
        val clusters = Option(workload).collect { case KMeans(k) => k }
        val passes = config.mode match {
          case SyncMode.FedAvg(localSteps) => config.maxIterations * localSteps
          case _                           => config.maxIterations
        }
        (workload.name, config.input, passes, clusters, config.mode.strategy)
      case Main.Batch(workload, config) => (workload.name, config.input, 1, None, "none")
      case _: Main.Bench                => throw new IllegalArgumentException("not a job")
    }
    val (rows, columns) = measure(input)
    val features = request.job match {
      case Main.Iterative(_: LogisticRegression, _, _) => columns - 1 // the last one is the label
      case _: Main.Iterative                           => columns
      case _                                           => 0
    }
    WorkloadProfile(
      algorithm,
      Files.size(input),
      rows,
      features,
      iterations,
      clusters,
      request.drivers,
      request.cores,
      sync
    )
  }

  /** The lines that are not blank, and the columns of the first line. */
  private def measure(input: Path): (Long, Int) =
    Using.resource(Files.newBufferedReader(input, ISO_8859_1)) { reader =>
      var line = reader.readLine()
      val columns = if (line == null) 0 else line.split(",", -1).length
      var rows = 0L
      while (line != null) {
        if (!line.isBlank) rows += 1
        line = reader.readLine()
      }
      (rows, columns)
    }

  /** The part of `allocate`'s output that goes into the run record. */
  def readSource(file: Path): AllocationSource = {
    val json = new ObjectMapper().readTree(Files.readString(file))
    def text(field: String): String =
      Option(json.path(field).textValue)
        .getOrElse(throw new IllegalArgumentException(s"$file has no '$field'"))
    AllocationSource(
      text("mode"),
      text("source"),
      Option(json.path("reason").textValue),
      Option(json.get("prediction")).filterNot(_.isNull)
    )
  }
}
