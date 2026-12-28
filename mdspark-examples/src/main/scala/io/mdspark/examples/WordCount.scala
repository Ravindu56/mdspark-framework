package io.mdspark.examples

import java.nio.file.Path
import java.util.Locale

import org.apache.spark.SparkContext

import io.mdspark.core.BatchWorkload

/** Counts each lower-cased word (MDS-WKL-001). */
object WordCount extends BatchWorkload {
  override def name: String = "wordcount"

  override def localSums(spark: SparkContext, partition: Path): Array[(String, Long)] =
    spark
      .textFile(partition.toUri.toString)
      .flatMap(words)
      .map(word => (word, 1L))
      .reduceByKey(_ + _)
      .collect()

  /** Splits on the same characters as Python's `str.split()`, which the prototype uses. Java's own
    * whitespace test leaves out the no-break spaces.
    */
  private[examples] def words(line: String): Iterator[String] = {
    val text = line.toLowerCase(Locale.ROOT)
    new Iterator[String] {
      private var position = skip(0, space = true)

      private def skip(from: Int, space: Boolean): Int = {
        var i = from
        while (i < text.length && isSpace(text.charAt(i)) == space) i += 1
        i
      }
      override def hasNext: Boolean = position < text.length
      override def next(): String = {
        if (!hasNext) throw new NoSuchElementException("no more words")
        val end = skip(position, space = false)
        val word = text.substring(position, end)
        position = skip(end, space = true)
        word
      }
    }
  }

  private def isSpace(c: Char): Boolean =
    Character.isWhitespace(c) || Character.isSpaceChar(c) || c == '\u0085'
}
