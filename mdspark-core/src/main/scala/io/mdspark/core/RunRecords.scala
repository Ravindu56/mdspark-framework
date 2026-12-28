package io.mdspark.core

import java.nio.file.{Files, Path}
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.Locale

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.{ObjectMapper, SerializationFeature}

/** Result files. Column names match the prototype, so its analysis scripts can read them. */
object RunRecords {
  private val json = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT)

  private def ordered(fields: (String, Any)*): java.util.Map[String, Any] = {
    val map = new java.util.LinkedHashMap[String, Any]()
    fields.foreach { case (key, value) => map.put(key, value) }
    map
  }

  def writeRank(output: Path, workload: IterativeWorkload, rank: Int, result: JobResult): Unit = {
    Files.createDirectories(output)
    val (change, objective) = workload.metricNames
    val header =
      s"iteration,spark_time_s,sync_time_s,iter_time_s,$change,$objective,barrier_wait_s,staleness"
    val rows = result.iterations.map { r =>
      "%d,%.6f,%.6f,%.6f,%s,%s,%.6f,%d".formatLocal(
        Locale.ROOT,
        r.iteration,
        r.computeTime,
        r.syncTime,
        r.totalTime,
        r.change,
        r.objective,
        r.barrierWait,
        r.staleness
      )
    }
    Files.write(output.resolve(s"${workload.name}_metrics_rank$rank.csv"), (header +: rows).asJava)
    ()
  }

  def writeManifest(
      config: JobConfig,
      workload: IterativeWorkload,
      syncMode: String,
      drivers: Int,
      dataset: Partitions,
      result: JobResult
  ): Unit = {
    writeJson(
      config.output,
      header(workload.name, syncMode, drivers) ++ Seq(
        "params" -> ordered(
          workload.parameters ++ Seq(
            "max_iter" -> config.maxIterations,
            "tol" -> config.tolerance,
            "seed" -> config.seed
          ) ++ (config.mode match {
            case SyncMode.Allreduce | SyncMode.Independent => Nil
            case SyncMode.FedAvg(steps)                    => Seq("local_steps" -> steps)
            case SyncMode.ParameterServer(bound)           => Seq("staleness_bound" -> bound)
          }): _*
        ),
        "dataset" -> describe(config.input, dataset),
        "rows_used" -> result.totalRows,
        "dropped_rows" -> (dataset.rows - result.totalRows),
        "iterations_run" -> result.iterationsRun,
        "converged" -> result.hasConverged,
        "final_objective" -> result.objective,
        "total_time_s" -> result.totalTime,
        "final_state" -> result.state,
        "statistics" -> result.statistics
      )
    )
  }

  def writeBatchRank(output: Path, name: String, rank: Int, result: BatchResult): Unit = {
    Files.createDirectories(output)
    val row = "%.6f,%.6f,%.6f,%.6f,%d".formatLocal(
      Locale.ROOT,
      result.computeTime,
      result.barrierWait,
      result.gatherTime,
      result.totalTime,
      result.localKeys
    )
    val header = "spark_time_s,barrier_wait_s,gather_time_s,total_time_s,local_keys"
    Files.write(output.resolve(s"${name}_metrics_rank$rank.csv"), Seq(header, row).asJava)
    ()
  }

  /** One `key<TAB>sum` line per key, in key order. */
  def writeSums(output: Path, name: String, sums: Map[String, Long]): Unit = {
    val writer = Files.newBufferedWriter(output.resolve(s"${name}_result.tsv"))
    try
      sums.keysIterator.toArray.sorted.foreach(key => writer.write(s"$key\t${sums(key)}\n"))
    finally writer.close()
  }

  def writeBatchManifest(
      config: BatchConfig,
      workload: BatchWorkload,
      drivers: Int,
      dataset: Partitions,
      result: BatchResult
  ): Unit = writeJson(
    config.output,
    header(workload.name, "none", drivers) ++ Seq(
      "params" -> ordered(workload.parameters: _*),
      "dataset" -> describe(config.input, dataset),
      "distinct_keys" -> result.sums.size,
      "total" -> result.sums.valuesIterator.sum,
      "total_time_s" -> result.totalTime
    )
  )

  private def header(app: String, syncMode: String, drivers: Int): Seq[(String, Any)] = Seq(
    "written_at" -> Instant.now().truncatedTo(ChronoUnit.SECONDS).toString,
    "code_revision" -> sys.env.getOrElse("MDSPARK_GIT_COMMIT", "unknown"),
    "app" -> app,
    "sync_mode" -> syncMode,
    "num_drivers" -> drivers
  )

  private def describe(input: Path, dataset: Partitions): java.util.Map[String, Any] = ordered(
    "path" -> input.toAbsolutePath.toString,
    "size_bytes" -> dataset.sizeBytes,
    "md5" -> dataset.md5,
    "input_rows" -> dataset.rows
  )

  private def writeJson(output: Path, fields: Seq[(String, Any)]): Unit =
    json.writeValue(output.resolve("run_manifest.json").toFile, ordered(fields: _*))
}
