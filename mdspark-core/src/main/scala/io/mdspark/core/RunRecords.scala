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
      s"iteration,spark_time_s,sync_time_s,iter_time_s,$change,$objective,barrier_wait_s"
    val rows = result.iterations.map { r =>
      "%d,%.6f,%.6f,%.6f,%s,%s,%.6f".formatLocal(
        Locale.ROOT,
        r.iteration,
        r.computeTime,
        r.syncTime,
        r.totalTime,
        r.change,
        r.objective,
        r.barrierWait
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
    val manifest = ordered(
      "written_at" -> Instant.now().truncatedTo(ChronoUnit.SECONDS).toString,
      "code_revision" -> sys.env.getOrElse("MDSPARK_GIT_COMMIT", "unknown"),
      "app" -> workload.name,
      "sync_mode" -> syncMode,
      "num_drivers" -> drivers,
      "params" -> ordered(
        workload.parameters ++ Seq(
          "max_iter" -> config.maxIterations,
          "tol" -> config.tolerance,
          "seed" -> config.seed
        ): _*
      ),
      "dataset" -> ordered(
        "path" -> config.input.toAbsolutePath.toString,
        "size_bytes" -> dataset.sizeBytes,
        "md5" -> dataset.md5,
        "input_rows" -> dataset.rows
      ),
      "rows_used" -> result.rowsUsed,
      "dropped_rows" -> (dataset.rows - result.rowsUsed),
      "iterations_run" -> result.iterations.size,
      "converged" -> result.converged,
      "final_objective" -> result.finalObjective,
      "total_time_s" -> result.totalTime,
      "final_state" -> result.state,
      "statistics" -> result.statistics
    )
    json.writeValue(config.output.resolve("run_manifest.json").toFile, manifest)
  }
}
