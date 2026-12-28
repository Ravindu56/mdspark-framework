package io.mdspark.sync

import io.mdspark.api.{SyncStrategy, Transport}

/** Synchronous Allreduce. The topology is chosen per job (D8). */
object Allreduce {
  val Topologies: Seq[String] = Seq("star", "ring", "tree", "native")

  def apply(topology: String, transport: Transport): SyncStrategy = topology match {
    case "star"   => new Star(transport)
    case "ring"   => new Ring(transport)
    case "tree"   => new Tree(transport)
    case "native" => new Native(transport)
    case other    =>
      throw new IllegalArgumentException(
        s"unknown topology '$other', expected one of ${Topologies.mkString(", ")}"
      )
  }

  /** Adds `values` to `target`, starting at `offset` in the target. */
  private def add(values: Array[Double], target: Array[Double], offset: Int = 0): Unit = {
    var i = 0
    while (i < values.length) { target(offset + i) += values(i); i += 1 }
  }

  /** Drivers send to the coordinator, which adds the updates in rank order and broadcasts the sum.
    * The fixed order makes the result independent of message timing.
    */
  private final class Star(transport: Transport) extends SyncStrategy {
    override def name: String = "allreduce-star"

    override def sync(update: Array[Double]): Array[Double] =
      if (transport.rank == 0) {
        val sum = update.clone()
        (1 until transport.size).foreach { source =>
          add(transport.receive(sum.length, source), sum)
        }
        transport.broadcast(sum, 0)
      } else {
        transport.send(update, 0)
        transport.broadcast(Array.emptyDoubleArray, 0)
      }
  }

  /** Every rank exchanges only with its two neighbours. The array is cut into one part per rank. In
    * the first round trip the parts are added up, in the second the finished parts are passed on.
    *
    * Each rank sends about twice the array, however many ranks there are, but it takes 2 x (ranks -
    * 1) steps. This suits large arrays. Each part is added up along one path, so all ranks end with
    * the same bits.
    */
  private final class Ring(transport: Transport) extends SyncStrategy {
    override def name: String = "allreduce-ring"
    private val size = transport.size
    private val rank = transport.rank

    override def sync(update: Array[Double]): Array[Double] = {
      val sum = update.clone()
      def start(part: Int): Int = (part.toLong * sum.length / size).toInt

      /** Sends one part to the right and hands the part that arrives from the left to `store`. */
      def exchange(send: Int, receive: Int)(store: (Array[Double], Int) => Unit): Unit = {
        val (out, in) = (Math.floorMod(send, size), Math.floorMod(receive, size))
        val arrived = transport.sendReceive(
          sum.slice(start(out), start(out + 1)),
          dest = (rank + 1) % size,
          length = start(in + 1) - start(in),
          source = Math.floorMod(rank - 1, size)
        )
        store(arrived, start(in))
      }

      (0 until size - 1).foreach { step =>
        exchange(rank - step, rank - step - 1)(add(_, sum, _))
      }
      (0 until size - 1).foreach { step =>
        exchange(rank + 1 - step, rank - step) { (part, offset) =>
          System.arraycopy(part, 0, sum, offset, part.length)
        }
      }
      sum
    }
  }

  /** Ranks add up in pairs, then pairs of pairs, up to the coordinator, which broadcasts the sum.
    * The coordinator receives log2(ranks) messages instead of one per driver.
    */
  private final class Tree(transport: Transport) extends SyncStrategy {
    override def name: String = "allreduce-tree"

    override def sync(update: Array[Double]): Array[Double] = {
      val sum = update.clone()
      val rank = transport.rank
      var distance = 1
      while (distance < transport.size && (rank & distance) == 0) {
        if (rank + distance < transport.size)
          add(transport.receive(sum.length, rank + distance), sum)
        distance *= 2
      }
      if (rank != 0) transport.send(sum, rank - distance)
      transport.broadcast(sum, 0)
    }
  }

  /** The MPI library's own Allreduce, kept as the measured comparison. */
  private final class Native(transport: Transport) extends SyncStrategy {
    override def name: String = "allreduce-native"
    override def sync(update: Array[Double]): Array[Double] = transport.allreduceSum(update)
  }
}
