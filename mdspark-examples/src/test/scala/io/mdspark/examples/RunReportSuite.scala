package io.mdspark.examples

import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}

import io.mdspark.core._
import io.mdspark.metrics._
import io.mdspark.sync.{Allreduce, InMemoryTransport}

class RunReportSuite extends SparkSuite {
  private val versions = Versions("0.1.0", "abc", None, None, "4.2.0", "25", "in-memory")
  private val group = new Cgroup {
    def limits: Limits = Limits(Some(2.0), Some(1024L))
    def cpuSeconds: Double = 1
    def memoryMib: Double = 300
    def throttledMs: Double = 0
    def oomKills: Long = 0
  }

  private def plan(workload: String): RunPlan = RunPlan(
    "run-1",
    versions,
    Some(Experiment("E1", 2, pilot = false)),
    workload,
    Nil,
    "file:///in",
    "allreduce",
    Some("star")
  )

  private def onlyRecord(folder: Path): JsonNode = {
    val lines = Files.readAllLines(folder.resolve(RunRecord.FileName))
    assertEquals(lines.size, 1)
    new ObjectMapper().readTree(lines.get(0))
  }

  private def run(input: String): Path = {
    val out = Files.createTempDirectory("mdspark-out")
    val file = Files.writeString(Files.createTempFile("points", ".csv"), input)
    val config = JobConfig(file, out.resolve("shared"), out, 5, 0.0, 42L, Some(Array(0.0, 9.0)))
    InMemoryTransport.run(3) { t =>
      val report = new RunReport(t, out, plan("kmeans"), System.currentTimeMillis())
      try {
        if (t.rank > 0) report.startSampling(Some(group))
        val result = IterativeJob.run(t, Allreduce("star", t), KMeans(2), config, () => spark)
        val limits = Limits(Some(2.0), Some(2048L))
        report.succeed(result, RankSetup(s"node-${t.rank}", 2, 512, limits, Some(group)))
      } catch {
        case e: Throwable => report.fail(e.toString); throw e
      } finally report.close()
    }
    out
  }

  test("a run leaves one record with every driver and iteration") {
    val record = onlyRecord(run("1\n2\n8\n9\n10\n"))
    assertEquals(record.get("outcome").asText, "succeeded")
    assertEquals(record.at("/dataset/rows_used").asInt, 5)
    assertEquals(record.at("/dataset/features").asInt, 1)
    assertEquals(record.at("/result/iterations").asInt, 5)
    assertEquals(record.at("/experiment/repetition").asInt, 2)
    val drivers = record.get("drivers").elements.asScala.toSeq
    assertEquals(drivers.map(_.get("rank").asInt), Seq(1, 2))
    assertEquals(drivers.map(_.get("rows").asInt), Seq(3, 2))
    assertEquals(drivers.map(_.get("host").asText), Seq("node-1", "node-2"))
    assertEquals(drivers.head.at("/requested/memory_mib").asInt, 2048)
    assertEquals(drivers.head.at("/enforced/memory_mib").asInt, 1024)
    assertEquals(drivers.head.at("/usage/memory_mib_peak").asInt, 300)
    assertEquals(drivers.head.get("cache_on_disk_mib").asDouble, 0.0)
    assertEquals(record.get("iterations").size, 10)
    val timing = record.get("timing")
    assert(timing.get("total_ms").asDouble >= timing.get("processing_ms").asDouble)
  }

  test("the launcher can record a run whose coordinator was killed, but only once") {
    val folder = Files.createTempDirectory("mdspark-killed")
    val pending = folder.resolve("pending.json")
    RunRecord.savePending(pending, folder, plan("kmeans"), System.currentTimeMillis() - 5000)
    val copy = Files.copy(pending, folder.resolve("copy.json"))
    RunRecord.recordPending(pending)
    RunRecord.recordPending(copy)
    val record = onlyRecord(folder)
    assertEquals(record.get("outcome").asText, "failed")
    assert(record.at("/timing/total_ms").asDouble >= 5000)
    assert(!Files.exists(pending))
  }

  test("a failed run leaves one record with the reason") {
    val folder = Files.createTempDirectory("mdspark-failed")
    InMemoryTransport.run(2) { t =>
      val report = new RunReport(t, folder, plan("kmeans"), System.currentTimeMillis())
      report.fail("first reason")
      report.fail("second reason")
      report.close()
    }
    val record = onlyRecord(folder)
    assertEquals(record.get("outcome").asText, "failed")
    assertEquals(record.get("error").asText, "first reason")
    assert(record.at("/dataset/md5").isNull)
  }
}
