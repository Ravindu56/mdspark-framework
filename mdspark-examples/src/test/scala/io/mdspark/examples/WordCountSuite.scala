package io.mdspark.examples

import java.nio.file.{Files, Path, Paths}

import com.fasterxml.jackson.databind.ObjectMapper

import io.mdspark.core.{BatchConfig, BatchJob, BatchResult}
import io.mdspark.sync.InMemoryTransport

class WordCountSuite extends SparkSuite {
  private val resources = Paths.get(getClass.getResource("/parity/wordcount").toURI)

  private def run(input: Path, drivers: Int): (BatchResult, Path) = {
    val out = Files.createTempDirectory("mdspark-out")
    val config = BatchConfig(input, out.resolve("shared"), out)
    val results = InMemoryTransport.run(drivers + 1) { t =>
      BatchJob.run(t, WordCount, config, () => spark)
    }
    (results.head, out)
  }

  test("any number of drivers gives the prototype's counts") {
    val expected = Files.readString(resources.resolve("expected.tsv"))
    for (drivers <- 1 to 3) {
      val (_, out) = run(resources.resolve("text.txt"), drivers)
      assertEquals(Files.readString(out.resolve("wordcount_result.tsv")), expected)
    }
  }

  test("more drivers than lines, and records of the run") {
    val (result, out) = run(Files.writeString(Files.createTempFile("text", ".txt"), "A a b"), 3)
    assertEquals(result.sums, Map("a" -> 2L, "b" -> 1L))
    val manifest = new ObjectMapper().readTree(out.resolve("run_manifest.json").toFile)
    assertEquals((manifest.get("distinct_keys").asInt, manifest.get("total").asInt), (2, 3))
    assertEquals(Files.readAllLines(out.resolve("wordcount_metrics_rank3.csv")).size, 2)
    assertEquals(Files.list(out.resolve("shared/partitions")).count(), 0L)
  }

  test("results larger than one message arrive complete") {
    val text = (0 until 200000).map(i => s"word-$i").grouped(20).map(_.mkString(" ")).mkString("\n")
    val (result, _) = run(Files.writeString(Files.createTempFile("large", ".txt"), text), 2)
    assertEquals(result.sums.size, 200000)
    assert(result.sums.valuesIterator.forall(_ == 1L))
  }

  test("an empty input gives an empty result") {
    assertEquals(run(Files.createTempFile("empty", ".txt"), 2)._1.sums, Map.empty[String, Long])
  }
}
