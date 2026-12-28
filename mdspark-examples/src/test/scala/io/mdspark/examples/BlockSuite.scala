package io.mdspark.examples

import java.nio.file.Files

import org.apache.spark.storage.StorageLevel

import io.mdspark.core.IterativeJob

class BlockSuite extends SparkSuite {
  test("every core gets the same number of tasks, of about the same size") {
    val rows = 40000
    val file = Files.createTempFile("rows", ".csv")
    Files.writeString(file, Seq.fill(rows)("1.0,2.0").mkString("\n"))
    val (blocks, columns) = Block.load(spark, file)
    val sizes = Block.collect(blocks)((_, block) => block.rows)
    assertEquals((columns, sizes.sum), (2, rows))
    assertEquals(sizes.length, 2 * spark.defaultParallelism)
    assert(sizes.max - sizes.min <= 2, sizes.mkString(" "))
    blocks.unpersist()
  }

  test("cached rows on disk are counted until they are dropped") {
    // Spark updates these numbers in the background.
    def becomes(expected: Double => Boolean): Boolean = (1 to 100).exists { _ =>
      expected(IterativeJob.cacheOnDiskMib(spark)) || { Thread.sleep(50); false }
    }
    val rows = spark.parallelize(Seq.fill(2)(Block(new Array[Double](1 << 17), 1)), 2)
    rows.persist(StorageLevel.DISK_ONLY).count()
    assert(becomes(mib => mib > 2 && mib < 2.1), IterativeJob.cacheOnDiskMib(spark).toString)
    rows.unpersist(blocking = true)
    assert(becomes(_ == 0.0))
  }
}
