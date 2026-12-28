package io.mdspark.core

import java.nio.file.{Files, Path}

class PartitionerSuite extends munit.FunSuite {
  private val folder = FunFixture[Path](_ => Files.createTempDirectory("mdspark"), _ => ())

  private def split(root: Path, text: String, n: Int): Partitions = {
    val input = Files.writeString(root.resolve("in.txt"), text)
    Partitioner.split(input, n, root)
  }
  private def contents(p: Partitions): Seq[String] = p.files.map(f => Files.readString(f))

  folder.test("line i goes to partition i mod n, byte for byte") { root =>
    val p = split(root, "a\nb\r\nc\n\nlast", 2)
    assertEquals(contents(p), Seq("a\nc\nlast", "b\r\n\n"))
    assertEquals((p.rows, p.sizeBytes), (4L, 12L))
  }

  folder.test("lines longer than the read buffer stay whole") { root =>
    val long = "x" * (3 << 20)
    assertEquals(contents(split(root, s"$long\nshort\n", 2)), Seq(s"$long\n", "short\n"))
  }

  folder.test("an empty input gives n empty partitions") { root =>
    val p = split(root, "", 3)
    assertEquals(contents(p), Seq("", "", ""))
    assertEquals(p.md5, "d41d8cd98f00b204e9800998ecf8427e")
  }

  folder.test("two runs do not share files, and removing one keeps the other") { root =>
    val (a, b) = (split(root, "a\n", 1), split(root, "b\n", 1))
    Partitioner.remove(a)
    assert(!Files.exists(a.files.head.getParent))
    assertEquals(contents(b), Seq("b\n"))
  }
}
