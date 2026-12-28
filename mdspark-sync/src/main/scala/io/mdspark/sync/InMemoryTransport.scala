package io.mdspark.sync

import java.util.concurrent.LinkedBlockingQueue

import scala.collection.mutable

import io.mdspark.api.Transport

/** N ranks as threads of one JVM, for tests and for the Spark baseline. */
object InMemoryTransport {

  /** State of one job. An abort is permanent: it also fails ranks that arrive after it. */
  private final class Shared(val size: Int) {
    val slots = new Array[AnyRef](size)
    private val queues = Array.fill(size, size)(mutable.Queue.empty[AnyRef])
    private var arrived = 0
    private var round = 0L
    private var aborted = false

    private def waitUntil(ready: => Boolean): Unit = {
      while (!ready && !aborted) wait()
      if (!ready) throw new IllegalStateException("the job was aborted")
    }

    def barrier(): Unit = synchronized {
      if (aborted) throw new IllegalStateException("the job was aborted")
      val current = round
      arrived += 1
      if (arrived == size) {
        arrived = 0
        round += 1
        notifyAll()
      } else waitUntil(round != current)
    }

    def put(values: AnyRef, source: Int, dest: Int): Unit = synchronized {
      queues(source)(dest).enqueue(values)
      notifyAll()
    }

    def take(source: Int, dest: Int): AnyRef = synchronized {
      waitUntil(queues(source)(dest).nonEmpty)
      queues(source)(dest).dequeue()
    }

    /** Takes turns, so that a fast rank cannot keep the others waiting. */
    def takeAny(dest: Int, after: Int): (Int, AnyRef) = synchronized {
      val order = (1 to size).map(i => (after + i) % size)
      waitUntil(order.exists(queues(_)(dest).nonEmpty))
      val source = order.find(queues(_)(dest).nonEmpty).get
      (source, queues(source)(dest).dequeue())
    }

    def abort(): Unit = synchronized {
      aborted = true
      notifyAll()
    }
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
    override def library: String = "in-memory"

    /** Every rank publishes a value, then reads all of them. */
    private def exchange[A](value: AnyRef)(read: Array[AnyRef] => A): A = {
      shared.slots(rank) = value
      shared.barrier()
      val result = read(shared.slots)
      shared.barrier()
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
      shared.put(values.clone(), rank, dest)

    override def receive(length: Int, source: Int): Array[Double] =
      doubles(shared.take(source, rank), length)

    private var lastSource = rank
    override def receiveAny(length: Int): (Int, Array[Double]) = {
      val (source, message) = shared.takeAny(rank, lastSource)
      lastSource = source
      (source, doubles(message, length))
    }

    private def doubles(message: AnyRef, length: Int): Array[Double] = {
      val values = message.asInstanceOf[Array[Double]]
      require(values.length == length, s"expected $length values, got ${values.length}")
      values
    }

    override def sendReceive(
        values: Array[Double],
        dest: Int,
        length: Int,
        source: Int
    ): Array[Double] = {
      send(values, dest) // never waits: the queues have no limit
      receive(length, source)
    }

    override def sendBytes(bytes: Array[Byte], dest: Int): Unit =
      shared.put(bytes.clone(), rank, dest)

    override def receiveBytes(source: Int): Array[Byte] =
      shared.take(source, rank).asInstanceOf[Array[Byte]]

    override def barrier(): Unit = shared.barrier()
    override def abort(code: Int): Unit = shared.abort()
    override def close(): Unit = barrier()
  }
}
