package io.mdspark.sync

import io.mdspark.api.Transport

/** Checks and times each Allreduce topology between the ranks of a job, without Spark. */
object AllreduceBench {

  /** `medianMs` is the median over the rounds of the slowest rank's time. */
  final case class Row(topology: String, values: Int, medianMs: Double)

  /** Collective. Throws if any sum is wrong. The first fifth of the rounds is not timed. */
  def run(transport: Transport, values: Int, rounds: Int): Seq[Row] = {
    require(values > 0 && rounds > 0, "values and rounds must be positive")
    // Whole numbers add up exactly in any order.
    val update = Array.tabulate(values)(i => (transport.rank + 1.0) * (i % 1000 + 1))
    val factor = transport.size * (transport.size + 1) / 2.0
    Allreduce.Topologies.map { topology =>
      val sync = Allreduce(topology, transport)
      val warmUp = rounds / 5
      val times = (0 until warmUp + rounds).map { _ =>
        transport.barrier()
        val started = System.nanoTime()
        val sum = sync.sync(update)
        val elapsed = (System.nanoTime() - started) / 1e6
        var i = 0
        while (i < values) {
          if (sum(i) != factor * (i % 1000 + 1))
            throw new IllegalStateException(s"$topology: wrong sum at $i on rank ${transport.rank}")
          i += 1
        }
        elapsed
      }
      // One row per rank, filled in by the sum, so that every rank sees all times.
      val timed = times.drop(warmUp).toArray
      val all = new Array[Double](transport.size * rounds)
      System.arraycopy(timed, 0, all, transport.rank * rounds, rounds)
      val shared = transport.allreduceSum(all)
      val slowest = (0 until rounds).map { round =>
        (0 until transport.size).map(rank => shared(rank * rounds + round)).max
      }.sorted
      Row(topology, values, slowest(rounds / 2))
    }
  }
}
