package io.mdspark.allocator

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration
import java.util.concurrent.{ExecutionException, TimeUnit, TimeoutException}

import scala.util.control.NonFatal

/** Asks the predictor (contract C1). A job must never fail because of the predictor, so every
  * problem is returned as a reason.
  */
final class PredictorClient(service: URI, timeout: Duration = Duration.ofSeconds(2)) {
  private val endpoint = URI.create(service.toString.stripSuffix("/") + "/v1/predict")

  def predict(profile: WorkloadProfile): Either[String, Prediction] = {
    val client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
    try {
      val request = HttpRequest
        .newBuilder(endpoint)
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(profile.toJson))
        .build()
      // The timeout of a request does not cover its body, so wait for the whole answer here.
      val response = client
        .sendAsync(request, HttpResponse.BodyHandlers.ofString())
        .get(timeout.toMillis, TimeUnit.MILLISECONDS)
      if (response.statusCode == 200) Right(Prediction.parse(response.body))
      else Left(s"the predictor answered ${response.statusCode}: ${response.body.take(200)}")
    } catch {
      case _: TimeoutException =>
        Left(s"the predictor did not answer within ${timeout.toMillis} ms")
      case e: ExecutionException => Left(s"the predictor is not reachable: ${e.getCause}")
      case NonFatal(e)           => Left(s"the predictor's answer is not valid: ${e.getMessage}")
    } finally client.shutdownNow()
  }
}
