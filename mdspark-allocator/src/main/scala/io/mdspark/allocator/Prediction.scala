package io.mdspark.allocator

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}

/** What is known about each driver of a job before launch (`WorkloadProfile` of contract C1). */
final case class WorkloadProfile(
    algorithm: String,
    datasetBytes: Long,
    rows: Long,
    features: Int,
    iterations: Int,
    clusters: Option[Int],
    drivers: Int,
    coresPerDriver: Int,
    syncStrategy: String
) {
  def toJson: String = {
    val fields = new java.util.LinkedHashMap[String, Any]()
    fields.put("algorithm", algorithm)
    fields.put("dataset_bytes", datasetBytes)
    fields.put("rows", rows)
    fields.put("features", features)
    fields.put("iterations", iterations)
    clusters.foreach(fields.put("k", _))
    fields.put("drivers", drivers)
    fields.put("cores_per_driver", coresPerDriver)
    fields.put("sync_strategy", syncStrategy)
    new ObjectMapper().writeValueAsString(fields)
  }
}

/** The parts of the predictor's answer that decide an allocation.
  *
  * @param demand
  *   the upper bounds of one driver's demand. None if the predictor does not know the workload.
  * @param answer
  *   the whole answer, for the run record
  */
final case class Prediction(
    status: String,
    reasons: Seq[String],
    demand: Option[Demand],
    answer: JsonNode
)

final case class Demand(cpuCores: Double, memoryMib: Double)

object Prediction {

  /** Reads an answer of the predictor. Throws IllegalArgumentException if it breaks the contract.
    */
  def parse(text: String): Prediction = {
    val answer = new ObjectMapper().readTree(text)
    def upper(field: String): Double = {
      val value = answer.path(field).path("upper")
      if (!value.isNumber || !(value.asDouble > 0) || value.asDouble.isInfinite)
        throw new IllegalArgumentException(s"$field.upper is not a positive number")
      value.asDouble
    }
    val status = answer.path("status").asText
    val demand = status match {
      case "ok" | "out_of_range" => Some(Demand(upper("cpu_cores"), upper("memory_mib")))
      case "unsupported"         => None
      case other                 => throw new IllegalArgumentException(s"unknown status '$other'")
    }
    val reasons = answer.path("reasons").elements.asScala.map(_.asText).toSeq
    Prediction(status, reasons, demand, answer)
  }
}
