package io.mdspark.core

/** How the drivers of an iterative job combine their work (spec §4.3). */
sealed trait SyncMode {

  /** As in the contracts C2 and C3. */
  def strategy: String
}

object SyncMode {

  /** The drivers share every step, so the model equals that of one driver. */
  case object Allreduce extends SyncMode {
    override def strategy: String = "allreduce"
  }

  /** Each driver takes `localSteps` steps on its own rows before the models are averaged. */
  final case class FedAvg(localSteps: Int) extends SyncMode {
    require(localSteps > 0, "a driver must take at least one local step")
    override def strategy: String = "fedavg"
  }

  /** Each driver trains alone until its own rows tell it to stop. The models are averaged once, at
    * the end. This is baseline B2 (spec §8).
    */
  case object Independent extends SyncMode {
    override def strategy: String = "none"
  }

  /** The drivers exchange updates with the coordinator, each at its own pace. A driver waits before
    * a round only if it has finished more than `stalenessBound` rounds more than the slowest one.
    */
  final case class ParameterServer(stalenessBound: Int) extends SyncMode {
    require(stalenessBound >= 0, "the staleness bound must not be negative")
    override def strategy: String = "parameter-server"
  }
}
