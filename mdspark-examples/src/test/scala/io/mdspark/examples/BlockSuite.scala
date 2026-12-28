package io.mdspark.examples

import java.nio.file.Files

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
  }
}
