package io.mdspark.core

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, DataInputStream, DataOutputStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Path

import scala.collection.mutable

import org.apache.spark.SparkContext

import io.mdspark.api.Transport

final case class BatchConfig(input: Path, sharedStorage: Path, output: Path)

/** One rank's view of a finished job. Only the coordinator holds `sums`. Times are in seconds, and
  * `computeTime` includes reading the partition.
  */
final case class BatchResult(
    sums: Map[String, Long],
    localKeys: Int,
    computeTime: Double,
    barrierWait: Double,
    gatherTime: Double,
    totalTime: Double,
    dataset: Option[Partitions],
    readyAtMs: Long,
    finishedAtMs: Long,
    processingTime: Double
) extends FinishedRun {
  override def rowsUsed: Option[Long] = dataset.map(_.rows)
  override def features: Option[Int] = None
  override def localRows: Option[Long] = None
  override def loadTimeMs: Option[Double] = None
  override def stateBytes: Option[Long] = None
  override def cacheOnDiskMib: Option[Double] = None
  override def converged: Option[Boolean] = None
  override def iterationsRun: Int = 1
  override def finalObjective: Option[Double] = None
  override def records: Seq[IterationRecord] = Nil
}

/** The coordinator (rank 0) and driver (ranks 1 to N) sides of a batch job. */
object BatchJob {

  /** `spark` is called on drivers only. */
  def run(
      transport: Transport,
      workload: BatchWorkload,
      config: BatchConfig,
      spark: () => SparkContext
  ): BatchResult = {
    val started = System.nanoTime()
    val shard = Shards.distribute(transport, config.input, config.sharedStorage)
    try {
      val context = shard.map(_ => spark())
      transport.barrier() // every driver is ready (MDS-EXE-007)
      val readyAtMs = System.currentTimeMillis()

      val computeStarted = System.nanoTime()
      val local = shard.fold(
        _ => Array.empty[(String, Long)],
        path => workload.localSums(context.toOption.get, path)
      )
      val computeTime = seconds(computeStarted)

      val waitStarted = System.nanoTime()
      transport.barrier()
      val barrierWait = seconds(waitStarted)

      val gatherStarted = System.nanoTime()
      val sums =
        if (transport.rank == 0) KeySums.receiveAll(transport)
        else {
          KeySums.send(transport, local)
          Map.empty[String, Long]
        }
      val gatherTime = seconds(gatherStarted)

      val result = BatchResult(
        sums,
        local.length,
        computeTime,
        barrierWait,
        gatherTime,
        seconds(started),
        shard.left.toOption,
        readyAtMs,
        System.currentTimeMillis(),
        processingTime = seconds(computeStarted)
      )
      RunRecords.writeBatchRank(config.output, workload.name, transport.rank, result)
      shard.left.foreach { partitions =>
        RunRecords.writeSums(config.output, workload.name, sums)
        RunRecords.writeBatchManifest(config, workload, transport.size - 1, partitions, result)
      }
      result
    } finally shard.left.foreach(Partitioner.remove)
  }

  private def seconds(since: Long): Double = (System.nanoTime() - since) / 1e9
}

/** Moves sums per key from the drivers to the coordinator, in chunks of bounded size. The
  * coordinator adds each chunk as it arrives, so it never holds more than one besides the total.
  */
private[core] object KeySums {
  val ChunkBytes: Int = 1 << 20

  /** Ends with an empty chunk. */
  def send(
      transport: Transport,
      sums: Array[(String, Long)],
      chunkBytes: Int = ChunkBytes
  ): Unit = {
    val buffer = new ByteArrayOutputStream()
    val out = new DataOutputStream(buffer)
    def flush(): Unit = if (buffer.size > 0) {
      transport.sendBytes(buffer.toByteArray, 0)
      buffer.reset()
    }
    sums.foreach { case (key, value) =>
      val bytes = key.getBytes(UTF_8)
      out.writeInt(bytes.length)
      out.write(bytes)
      out.writeLong(value)
      if (buffer.size >= chunkBytes) flush()
    }
    flush()
    transport.sendBytes(Array.emptyByteArray, 0)
  }

  def receiveAll(transport: Transport): Map[String, Long] = {
    val total = mutable.HashMap.empty[String, Long]
    (1 until transport.size).foreach { source =>
      var chunk = transport.receiveBytes(source)
      while (chunk.nonEmpty) {
        val in = new DataInputStream(new ByteArrayInputStream(chunk))
        while (in.available() > 0) {
          val key = new String(in.readNBytes(in.readInt()), UTF_8)
          val value = in.readLong()
          total.updateWith(key)(old => Some(Math.addExact(old.getOrElse(0L), value)))
        }
        chunk = transport.receiveBytes(source)
      }
    }
    total.toMap
  }
}
