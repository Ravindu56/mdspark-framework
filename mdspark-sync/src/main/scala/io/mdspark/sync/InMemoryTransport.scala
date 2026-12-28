package io.mdspark.sync

import java.util.concurrent.{CyclicBarrier, LinkedBlockingQueue}

import io.mdspark.api.Transport

/** N ranks as threads of one JVM, for tests. */
object InMemoryTransport {
  private final class Shared(val size: Int) {
    val barrier = new CyclicBarrier(size)
    val slots = new Array[AnyRef](size)
    val queues: Array[Array[LinkedBlockingQueue[Array[Double]]]] =
      Array.fill(size, size)(new LinkedBlockingQueue[Array[Double]]())
  }

  def create(size: Int): IndexedSeq[Transport] = {
    val shared = new Shared(size)
    (0 until size).map(new Rank(_, shared))
  }

  /** Runs `body` on `size` ranks and returns their results, or throws the first failure. */
  def run[A](size: Int)(body: Transport => A): IndexedSeq[A] = {
    val outcomes = new Array[Either[Throwable, A]](size)
    val failures = new LinkedBlockingQueue[Throwable]()
    val threads = create(size).map { transport =>
      val thread = new Thread(
        () =>
          outcomes(transport.rank) =
            try Right(body(transport))
            catch {
              case e: Throwable =>
                failures.add(e)
                transport.abort(1)
                Left(e)
            },
        s"rank-${transport.rank}"
      )
      thread.start()
      thread
    }
    threads.foreach(_.join())
    Option(failures.peek()).foreach(e => throw e)
    outcomes.toIndexedSeq.collect { case Right(value) => value }
  }

  private final class Rank(val rank: Int, shared: Shared) extends Transport {
    override def size: Int = shared.size

    /** Every rank publishes a value, then reads all of them. */
    private def exchange[A](value: AnyRef)(read: Array[AnyRef] => A): A = {
      shared.slots(rank) = value
      shared.barrier.await()
      val result = read(shared.slots)
      shared.barrier.await()
      result
    }

    override def allreduceSum(values: Array[Double]): Array[Double] =
      exchange(values) { slots =>
        val sum = new Array[Double](values.length)
        slots.foreach { slot =>
          val other = slot.asInstanceOf[Array[Double]]
          require(other.length == sum.length, "all ranks must pass the same length")
          var i = 0
          while (i < sum.length) { sum(i) += other(i); i += 1 }
        }
        sum
      }

    override def broadcast(values: Array[Double], root: Int): Array[Double] =
      exchange(values)(_(root).asInstanceOf[Array[Double]].clone())

    override def broadcastBytes(bytes: Array[Byte], root: Int): Array[Byte] =
      exchange(bytes)(_(root).asInstanceOf[Array[Byte]].clone())

    override def send(values: Array[Double], dest: Int): Unit =
      shared.queues(rank)(dest).put(values.clone())

    override def receive(length: Int, source: Int): Array[Double] = {
      val values = shared.queues(source)(rank).take()
      require(values.length == length, s"expected $length values, got ${values.length}")
      values
    }

    override def barrier(): Unit = { shared.barrier.await(); () }
    override def abort(code: Int): Unit = shared.barrier.reset()
    override def close(): Unit = barrier()
  }
}
