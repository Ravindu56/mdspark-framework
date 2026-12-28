package io.mdspark.sync

import io.mdspark.api.{SyncStrategy, Transport}

/** Synchronous Allreduce. The topology is chosen per job (D8). */
object Allreduce {
  val Topologies: Seq[String] = Seq("star", "native")

  def apply(topology: String, transport: Transport): SyncStrategy = topology match {
    case "star"          => new Star(transport)
    case "native"        => new Native(transport)
    case "ring" | "tree" =>
      throw new IllegalArgumentException(s"topology '$topology' is not implemented yet")
    case other =>
      throw new IllegalArgumentException(
        s"unknown topology '$other', expected one of ${Topologies.mkString(", ")}"
      )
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
          val other = transport.receive(sum.length, source)
          var i = 0
          while (i < sum.length) { sum(i) += other(i); i += 1 }
        }
        transport.broadcast(sum, 0)
      } else {
        transport.send(update, 0)
        transport.broadcast(Array.emptyDoubleArray, 0)
      }
  }

  /** The MPI library's own Allreduce, kept as the measured comparison. */
  private final class Native(transport: Transport) extends SyncStrategy {
    override def name: String = "allreduce-native"
    override def sync(update: Array[Double]): Array[Double] = transport.allreduceSum(update)
  }
}
