package io.mdspark.metrics

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.nio.file.StandardOpenOption.{APPEND, CREATE}
import java.time.Instant
import java.time.temporal.ChronoUnit

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode

/** One iteration on one driver. `change` is None if there was nothing to compare with. */
final case class IterationTimes(
    iteration: Int,
    computeMs: Double,
    syncMs: Double,
    barrierWaitMs: Double,
    totalMs: Double,
    change: Option[Double],
    objective: Double
)

/** What a driver reports to the coordinator at the end of a run. */
final case class DriverReport(
    rank: Int,
    host: String,
    rows: Option[Long],
    cores: Int,
    heapMib: Long,
    requested: Limits,
    enforced: Limits,
    usage: Option[Usage],
    loadMs: Option[Double],
    stateBytes: Option[Long],
    cacheOnDiskMib: Option[Double],
    iterations: Seq[IterationTimes]
)

final case class Experiment(id: String, repetition: Int, pilot: Boolean)

final case class Versions(
    framework: String,
    commit: String,
    predictor: Option[String],
    deploy: Option[String],
    spark: String,
    java: String,
    mpi: String
)

/** Where the drivers' limits came from. `prediction` is the predictor's answer, unchanged. */
final case class AllocationSource(
    mode: String = "static",
    source: String = "static",
    reason: Option[String] = None,
    prediction: Option[JsonNode] = None
)

final case class Dataset(bytes: Long, md5: String, rows: Long)

/** What is known before the run starts. */
final case class RunPlan(
    runId: String,
    versions: Versions,
    experiment: Option[Experiment],
    workload: String,
    params: Seq[(String, Any)],
    datasetUri: String,
    strategy: String,
    topology: Option[String],
    localSteps: Option[Int] = None,
    stalenessBound: Option[Int] = None,
    allocation: AllocationSource = AllocationSource(),
    engine: String = "mdspark"
)

/** What the coordinator knows after a successful run. */
final case class RunResult(
    dataset: Dataset,
    rowsUsed: Option[Long],
    features: Option[Int],
    startupMs: Double,
    processingMs: Double,
    totalMs: Double,
    converged: Option[Boolean],
    iterations: Int,
    objective: Option[Double]
)

/** Writes run records (contract C3): one JSON object per line and run. */
object RunRecord {
  val FileName = "runs.jsonl"
  private val json = new ObjectMapper()

  def append(folder: Path, record: AnyRef): Unit = {
    Files.createDirectories(folder)
    val line = json.writeValueAsString(record) + "\n"
    Files.write(folder.resolve(FileName), line.getBytes(UTF_8), CREATE, APPEND)
    ()
  }

  /** Stores what is needed to record a failure if this process is killed without warning. */
  def savePending(pending: Path, folder: Path, plan: RunPlan, startedAtMs: Long): Unit = {
    val content = obj(
      "folder" -> folder.toAbsolutePath.toString,
      "started_at_ms" -> startedAtMs,
      "record" -> failed(plan, "the job was killed before it finished", 0)
    )
    Files.write(pending, json.writeValueAsBytes(content))
    ()
  }

  /** Records the failure of a killed run, and removes `pending`. A run that is already in the file
    * is not recorded again.
    */
  def recordPending(pending: Path): Unit = {
    val content = json.readTree(pending.toFile)
    val folder = Path.of(content.get("folder").asText)
    val record = content.get("record").asInstanceOf[ObjectNode]
    val runId = record.get("run_id").asText
    val file = folder.resolve(FileName)
    val known = Files.exists(file) &&
      Files.readAllLines(file).asScala.exists(json.readTree(_).path("run_id").asText == runId)
    if (!known) {
      record.put("written_at", now())
      val total = System.currentTimeMillis() - content.get("started_at_ms").asLong
      record.get("timing").asInstanceOf[ObjectNode].put("total_ms", total.toDouble)
      append(folder, record)
    }
    Files.delete(pending)
  }

  private def now(): String = Instant.now().truncatedTo(ChronoUnit.SECONDS).toString

  /** A driver's share of the record, to send to the coordinator. */
  def encode(report: DriverReport): Array[Byte] = json.writeValueAsBytes(
    obj(
      "load_ms" -> report.loadMs,
      "driver" -> driver(report),
      "iterations" -> iterations(report).asJava
    )
  )

  /** @param drivers what `encode` returned on each driver, in rank order */
  def succeeded(
      plan: RunPlan,
      result: RunResult,
      drivers: Seq[Array[Byte]]
  ): java.util.Map[String, Any] = {
    val shares = drivers.map(json.readTree(_))
    val loads = shares.map(_.get("load_ms")).filterNot(_.isNull).map(_.asDouble)
    record(plan, "succeeded", None)(
      "dataset" -> obj(
        "uri" -> plan.datasetUri,
        "bytes" -> result.dataset.bytes,
        "md5" -> result.dataset.md5,
        "rows" -> result.dataset.rows,
        "rows_used" -> result.rowsUsed,
        "features" -> result.features
      ),
      "timing" -> obj(
        "startup_ms" -> result.startupMs,
        "load_ms" -> (if (loads.isEmpty) None else Some(loads.max)),
        "processing_ms" -> result.processingMs,
        "total_ms" -> result.totalMs
      ),
      "result" -> obj(
        "converged" -> result.converged,
        "iterations" -> result.iterations,
        "objective" -> result.objective
      ),
      "drivers" -> shares.map(_.get("driver")).asJava,
      "iterations" -> shares.flatMap(_.get("iterations").elements.asScala).asJava
    )
  }

  /** A run that ended early. Nothing measured before the failure is kept, except the time. */
  def failed(plan: RunPlan, error: String, totalMs: Double): java.util.Map[String, Any] =
    record(plan, "failed", Some(error))(
      "dataset" -> obj(
        "uri" -> plan.datasetUri,
        "bytes" -> None,
        "md5" -> None,
        "rows" -> None,
        "rows_used" -> None,
        "features" -> None
      ),
      "timing" -> obj(
        "startup_ms" -> None,
        "load_ms" -> None,
        "processing_ms" -> None,
        "total_ms" -> totalMs
      ),
      "result" -> obj("converged" -> None, "iterations" -> 0, "objective" -> None),
      "drivers" -> Seq.empty[Any].asJava,
      "iterations" -> Seq.empty[Any].asJava
    )

  private def record(plan: RunPlan, outcome: String, error: Option[String])(
      rest: (String, Any)*
  ): java.util.Map[String, Any] = {
    val v = plan.versions
    obj(
      Seq[(String, Any)](
        "schema_version" -> 1,
        "run_id" -> plan.runId,
        "written_at" -> now(),
        "outcome" -> outcome,
        "error" -> error,
        "versions" -> obj(
          "framework" -> v.framework,
          "framework_commit" -> v.commit,
          "predictor" -> v.predictor,
          "deploy" -> v.deploy,
          "spark" -> v.spark,
          "java" -> v.java,
          "mpi" -> v.mpi
        ),
        "experiment" -> plan.experiment.map(e =>
          obj("id" -> e.id, "repetition" -> e.repetition, "pilot" -> e.pilot)
        ),
        "engine" -> plan.engine,
        "workload" -> obj("name" -> plan.workload, "params" -> obj(plan.params: _*)),
        "sync" -> obj(
          "strategy" -> plan.strategy,
          "topology" -> plan.topology,
          "staleness_bound" -> plan.stalenessBound,
          "local_steps" -> plan.localSteps
        ),
        "allocation" -> obj(
          "mode" -> plan.allocation.mode,
          "source" -> plan.allocation.source,
          "reason" -> plan.allocation.reason,
          "prediction" -> plan.allocation.prediction
        )
      ) ++ rest: _*
    )
  }

  private def limits(l: Limits): java.util.Map[String, Any] =
    obj("cpu" -> l.cpu, "memory_mib" -> l.memoryMib)

  private def driver(d: DriverReport): java.util.Map[String, Any] = obj(
    "rank" -> d.rank,
    "host" -> d.host,
    "rows" -> d.rows,
    "cores" -> d.cores,
    "heap_mib" -> d.heapMib,
    "cache_on_disk_mib" -> d.cacheOnDiskMib,
    "requested" -> limits(d.requested),
    "enforced" -> limits(d.enforced),
    "usage" -> d.usage.map(u =>
      obj(
        "samples" -> u.samples,
        "cpu_cores_mean" -> u.cpuCoresMean,
        "cpu_cores_p95" -> u.cpuCoresP95,
        "memory_mib_p95" -> u.memoryMibP95,
        "memory_mib_peak" -> u.memoryMibPeak,
        "heap_mib_peak" -> u.heapMibPeak,
        "cpu_throttled_ms" -> u.cpuThrottledMs,
        "oom_kills" -> u.oomKills
      )
    )
  )

  private def iterations(d: DriverReport): Seq[java.util.Map[String, Any]] = d.iterations.map { i =>
    obj(
      "rank" -> d.rank,
      "iteration" -> i.iteration,
      "compute_ms" -> i.computeMs,
      "sync_ms" -> i.syncMs,
      "barrier_wait_ms" -> i.barrierWaitMs,
      "total_ms" -> i.totalMs,
      "serialize_ms" -> None,
      "state_bytes" -> d.stateBytes,
      "change" -> i.change,
      "objective" -> i.objective
    )
  }

  /** An object with its fields in this order. None becomes null. */
  private def obj(fields: (String, Any)*): java.util.Map[String, Any] = {
    val map = new java.util.LinkedHashMap[String, Any]()
    fields.foreach {
      case (key, None)        => map.put(key, null)
      case (key, Some(value)) => map.put(key, value)
      case (key, value)       => map.put(key, value)
    }
    map
  }
}
