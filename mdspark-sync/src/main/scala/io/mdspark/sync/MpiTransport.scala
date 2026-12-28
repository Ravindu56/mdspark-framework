package io.mdspark.sync

import java.lang.foreign.{Arena, MemorySegment}
import java.lang.foreign.ValueLayout.{JAVA_BYTE, JAVA_DOUBLE, JAVA_INT}

import io.mdspark.api.Transport

/** Transport over Open MPI. The process must have been started by `mpirun`. */
final class MpiTransport extends Transport {
  private val owner = Thread.currentThread()
  private val Tag = 1

  MpiLibrary.init()
  val rank: Int = MpiLibrary.rank()
  val size: Int = MpiLibrary.size()
  val library: String = MpiLibrary.version()

  /** Runs `body` with native memory that is freed afterwards. */
  private def native[A](body: Arena => A): A = {
    if (Thread.currentThread() ne owner)
      throw new IllegalStateException("MPI must be called from the thread that initialised it")
    val arena = Arena.ofConfined()
    try body(arena)
    finally arena.close()
  }

  private def broadcastLength(arena: Arena, length: Int, root: Int): Int = {
    val buffer = arena.allocate(JAVA_INT)
    buffer.set(JAVA_INT, 0L, length)
    MpiLibrary.broadcast(buffer, JAVA_INT.byteSize().toInt, MpiLibrary.ByteType, root)
    buffer.get(JAVA_INT, 0L)
  }

  override def allreduceSum(values: Array[Double]): Array[Double] = native { arena =>
    val send = arena.allocateFrom(JAVA_DOUBLE, values: _*)
    val receive = arena.allocate(JAVA_DOUBLE, values.length.toLong)
    MpiLibrary.allreduceSum(send, receive, values.length)
    receive.toArray(JAVA_DOUBLE)
  }

  override def broadcast(values: Array[Double], root: Int): Array[Double] = native { arena =>
    val length = broadcastLength(arena, if (rank == root) values.length else 0, root)
    val buffer = arena.allocate(JAVA_DOUBLE, length.toLong)
    if (rank == root) MemorySegment.copy(values, 0, buffer, JAVA_DOUBLE, 0L, length)
    MpiLibrary.broadcast(buffer, length, MpiLibrary.DoubleType, root)
    buffer.toArray(JAVA_DOUBLE)
  }

  override def broadcastBytes(bytes: Array[Byte], root: Int): Array[Byte] = native { arena =>
    val length = broadcastLength(arena, if (rank == root) bytes.length else 0, root)
    val buffer = arena.allocate(JAVA_BYTE, length.toLong)
    if (rank == root) MemorySegment.copy(bytes, 0, buffer, JAVA_BYTE, 0L, length)
    MpiLibrary.broadcast(buffer, length, MpiLibrary.ByteType, root)
    buffer.toArray(JAVA_BYTE)
  }

  override def send(values: Array[Double], dest: Int): Unit = native { arena =>
    MpiLibrary.send(
      arena.allocateFrom(JAVA_DOUBLE, values: _*),
      values.length,
      MpiLibrary.DoubleType,
      dest,
      Tag
    )
  }

  override def receive(length: Int, source: Int): Array[Double] = native { arena =>
    val buffer = arena.allocate(JAVA_DOUBLE, length.toLong)
    MpiLibrary.receive(buffer, length, MpiLibrary.DoubleType, source, Tag)
    buffer.toArray(JAVA_DOUBLE)
  }

  override def receiveAny(length: Int): (Int, Array[Double]) = native { arena =>
    val buffer = arena.allocate(JAVA_DOUBLE, length.toLong)
    val source = MpiLibrary.receiveAny(buffer, length, MpiLibrary.DoubleType, Tag)
    (source, buffer.toArray(JAVA_DOUBLE))
  }

  override def sendReceive(
      values: Array[Double],
      dest: Int,
      length: Int,
      source: Int
  ): Array[Double] = native { arena =>
    val out = arena.allocateFrom(JAVA_DOUBLE, values: _*)
    val in = arena.allocate(JAVA_DOUBLE, length.toLong)
    MpiLibrary.sendReceive(out, values.length, dest, in, length, source, Tag)
    in.toArray(JAVA_DOUBLE)
  }

  override def sendBytes(bytes: Array[Byte], dest: Int): Unit = native { arena =>
    val length = arena.allocateFrom(JAVA_INT, bytes.length)
    MpiLibrary.send(length, JAVA_INT.byteSize().toInt, MpiLibrary.ByteType, dest, Tag)
    val buffer = arena.allocateFrom(JAVA_BYTE, bytes: _*)
    MpiLibrary.send(buffer, bytes.length, MpiLibrary.ByteType, dest, Tag)
  }

  override def receiveBytes(source: Int): Array[Byte] = native { arena =>
    val length = arena.allocate(JAVA_INT)
    MpiLibrary.receive(length, JAVA_INT.byteSize().toInt, MpiLibrary.ByteType, source, Tag)
    val count = length.get(JAVA_INT, 0L)
    val buffer = arena.allocate(JAVA_BYTE, count.toLong)
    MpiLibrary.receive(buffer, count, MpiLibrary.ByteType, source, Tag)
    buffer.toArray(JAVA_BYTE)
  }

  override def barrier(): Unit = native(_ => MpiLibrary.barrier())
  override def abort(code: Int): Unit = MpiLibrary.abort(code)
  override def close(): Unit = native(_ => MpiLibrary.finish())
}
