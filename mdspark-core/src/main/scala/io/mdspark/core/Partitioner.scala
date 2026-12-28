package io.mdspark.core

import java.io.{BufferedOutputStream, OutputStream}
import java.nio.file.{Files, Path}
import java.security.MessageDigest
import java.time.{LocalDateTime, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.{Comparator, HexFormat, UUID}

/** What was split: enough to identify the dataset later. `rows` counts non-blank lines. */
final case class Partitions(files: Seq[Path], rows: Long, sizeBytes: Long, md5: String)

/** Splits a text file so that line `i` goes to partition `i mod n` (MDS-EXE-002).
  *
  * Reads the input once, in fixed-size chunks, so memory use does not grow with the file. Each run
  * gets its own folder, so jobs that share storage do not overwrite each other.
  */
object Partitioner {
  private val ChunkSize = 1 << 20
  private val RunPrefix = "run-"

  def split(input: Path, n: Int, sharedStorage: Path): Partitions = {
    require(n > 0, s"need at least one partition, got $n")
    val time =
      LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss"))
    val folder =
      sharedStorage
        .resolve("partitions")
        .resolve(s"$RunPrefix$time-${UUID.randomUUID().toString.take(8)}")
    Files.createDirectories(folder)
    val files = (0 until n).map(i => folder.resolve(s"partition_$i.txt").toAbsolutePath)
    val outputs: Array[OutputStream] =
      files
        .map(f => new BufferedOutputStream(Files.newOutputStream(f), 1 << 16): OutputStream)
        .toArray
    val digest = MessageDigest.getInstance("MD5")
    var line = 0L
    var rows = 0L
    var size = 0L
    var blank = true
    val in = Files.newInputStream(input)
    try {
      val chunk = new Array[Byte](ChunkSize)
      var read = in.read(chunk)
      while (read >= 0) {
        digest.update(chunk, 0, read)
        size += read
        var start = 0
        var i = 0
        while (i < read) {
          val b = chunk(i)
          if (b == '\n') {
            outputs((line % n).toInt).write(chunk, start, i + 1 - start)
            start = i + 1
            line += 1
            if (!blank) rows += 1
            blank = true
          } else if (b != ' ' && b != '\t' && b != '\r') blank = false
          i += 1
        }
        if (start < read) outputs((line % n).toInt).write(chunk, start, read - start)
        read = in.read(chunk)
      }
      if (!blank) rows += 1
    } finally {
      in.close()
      outputs.foreach(_.close())
    }
    Partitions(files, rows, size, HexFormat.of().formatHex(digest.digest()))
  }

  /** Deletes the run folder of these partitions, and nothing else. */
  def remove(partitions: Partitions): Unit = partitions.files.headOption.foreach { file =>
    val folder = file.getParent
    if (folder.getFileName.toString.startsWith(RunPrefix)) {
      val tree = Files.walk(folder)
      try tree.sorted(Comparator.reverseOrder[Path]()).forEach(p => Files.delete(p))
      finally tree.close()
    }
  }
}
