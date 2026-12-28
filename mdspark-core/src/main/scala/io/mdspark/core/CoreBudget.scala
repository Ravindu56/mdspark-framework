package io.mdspark.core

/** Spark cores for one driver and where the value came from (MDS-EXE-008). */
final case class CoreBudget(cores: Int, source: String)

object CoreBudget {

  /** Order: SLOTS_OVERRIDE, the explicit argument, then the visible CPUs divided by the drivers. */
  def resolve(
      env: Map[String, String],
      argument: Option[Int],
      visibleCpus: Int,
      drivers: Int
  ): CoreBudget =
    env.get("SLOTS_OVERRIDE").map(_.trim).filter(_.nonEmpty) match {
      case Some(text) =>
        val cores = text.toIntOption
          .filter(_ > 0)
          .getOrElse(
            throw new IllegalArgumentException(
              s"SLOTS_OVERRIDE must be a positive integer, got '$text'"
            )
          )
        CoreBudget(cores, "SLOTS_OVERRIDE")
      case None =>
        argument match {
          case Some(cores) =>
            require(cores > 0, s"--cores must be positive, got $cores")
            CoreBudget(cores, "--cores")
          case None =>
            CoreBudget(math.max(1, math.ceil(visibleCpus.toDouble / drivers).toInt), "computed")
        }
    }
}
