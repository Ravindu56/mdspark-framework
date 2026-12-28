package io.mdspark.allocator

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}

/** The limits of one driver container. All drivers of a job get the same, because their partitions
  * are equal in size.
  */
final case class DriverSize(cpu: Double, memoryMib: Long) {
  require(cpu > 0, s"a driver needs more than $cpu CPUs")
  require(
    memoryMib >= Allocator.MinMemoryMib,
    s"a driver needs at least ${Allocator.MinMemoryMib} MiB, not $memoryMib"
  )

  /** The JVM heap that leaves room for the rest of the container. */
  def heapMib: Long = memoryMib - Allocator.NonHeapMib
}

/** The room for drivers on the smallest node, and how many drivers it must take. */
final case class Node(cpus: Double, memoryMib: Long, drivers: Int)

/** @param source
  *   `static`, `prediction` or `fallback`, as in the run record (contract C3)
  * @param reason
  *   why the fallback was used
  */
final case class Allocation(
    mode: String,
    source: String,
    reason: Option[String],
    prediction: Option[JsonNode],
    size: DriverSize
) {
  def toJson: String = {
    val json = new ObjectMapper()
    val fields = json.createObjectNode()
    fields.put("mode", mode).put("source", source).put("reason", reason.orNull)
    fields.set[JsonNode]("prediction", prediction.getOrElse(json.nullNode))
    fields.put("cpu", size.cpu).put("memory_mib", size.memoryMib).put("heap_mib", size.heapMib)
    json.writeValueAsString(fields)
  }
}

/** Sizes the drivers of a job before launch (decision D14, ADR 0006). */
object Allocator {

  /** Added to the predictor's upper bound. */
  val Headroom = 0.1

  /** JVM memory outside the heap, and MPI. Drivers used about 350 MiB for it. */
  val NonHeapMib = 512L

  /** Spark refuses to start with a heap below 450 MiB. */
  val MinMemoryMib = 1024L
  private val MemoryStepMib = 64L

  def static(size: DriverSize): Allocation = Allocation("static", "static", None, None, size)

  /** The upper bound plus headroom, or `fallback` if there is no prediction to trust. */
  def predicted(prediction: Either[String, Prediction], fallback: DriverSize): Allocation = {
    def fallBack(reason: String, answer: Option[JsonNode]) =
      Allocation("predicted", "fallback", Some(reason), answer, fallback)
    prediction match {
      case Left(reason)                                     => fallBack(reason, None)
      case Right(Prediction("ok", _, Some(demand), answer)) =>
        Allocation("predicted", "prediction", None, Some(answer), sizeFor(demand))
      case Right(other) =>
        val reasons = if (other.reasons.isEmpty) "" else other.reasons.mkString(": ", "; ", "")
        fallBack(s"${other.status}$reasons", Some(other.answer))
    }
  }

  /** What is missing if a node cannot take its drivers. */
  def shortfall(size: DriverSize, node: Node): Option[String] = {
    val (cpus, memory) = (size.cpu * node.drivers, size.memoryMib * node.drivers)
    val missing = Seq(
      Option.when(cpus > node.cpus + 1e-9)(f"$cpus%.1f CPUs needed and ${node.cpus}%.1f available"),
      Option.when(memory > node.memoryMib)(
        s"$memory MiB needed and ${node.memoryMib} MiB available"
      )
    ).flatten
    Option.when(missing.nonEmpty)(
      s"${node.drivers} drivers do not fit on a node: ${missing.mkString("; ")}"
    )
  }

  private def sizeFor(demand: Demand): DriverSize = {
    // The small constant keeps 2.0 * 1.1 from becoming 2.3.
    def roundUp(value: Double, step: Double): Long = math.ceil(value / step - 1e-9).toLong
    val cpu = roundUp(demand.cpuCores * (1 + Headroom) * 10, 1) / 10.0
    val memory = roundUp(demand.memoryMib * (1 + Headroom), MemoryStepMib.toDouble) * MemoryStepMib
    DriverSize(math.max(1.0, cpu), math.max(MinMemoryMib, memory))
  }
}
