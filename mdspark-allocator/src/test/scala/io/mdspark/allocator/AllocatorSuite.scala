package io.mdspark.allocator

import java.net.{InetSocketAddress, ServerSocket, URI}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.time.Duration

import com.fasterxml.jackson.databind.ObjectMapper
import com.sun.net.httpserver.HttpServer

class AllocatorSuite extends munit.FunSuite {
  // The tests of a module run in its own folder or in the root of the build.
  private val examples = Seq("", "..")
    .map(Path.of(_, "mdspark-api/contracts/predictor/v1/examples"))
    .find(Files.isDirectory(_))
    .get
  private def example(name: String): String = Files.readString(examples.resolve(name))
  private val fallback = DriverSize(2, 3072)
  private val profile = WorkloadProfile(
    "kmeans",
    datasetBytes = 1073741824,
    rows = 12000000,
    features = 20,
    iterations = 30,
    clusters = Some(8),
    drivers = 4,
    coresPerDriver = 2,
    syncStrategy = "allreduce"
  )

  private def allocate(answer: String): Allocation =
    Allocator.predicted(Right(Prediction.parse(answer)), fallback)

  /** Runs `body` with the address of a service that gives this answer. */
  private def serving[A](status: Int, answer: String, delayMs: Long = 0)(body: URI => A): A = {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext(
      "/v1/predict",
      exchange => {
        val same = new ObjectMapper().readTree(exchange.getRequestBody) ==
          new ObjectMapper().readTree(example("valid/WorkloadProfile-kmeans.json"))
        val bytes = (if (same) answer else "unexpected request").getBytes(UTF_8)
        // The headers come at once, and the body late.
        exchange.sendResponseHeaders(status, bytes.length.toLong)
        Thread.sleep(delayMs)
        exchange.getResponseBody.write(bytes)
        exchange.close()
      }
    )
    server.start()
    try body(URI.create(s"http://127.0.0.1:${server.getAddress.getPort}/"))
    finally server.stop(0)
  }

  test("the upper bound plus 10%, rounded up") {
    // 2.4 cores and 2600 MiB
    val allocation = allocate(example("valid/Prediction-ok.json"))
    assertEquals(allocation.source, "prediction")
    assertEquals(allocation.size, DriverSize(2.7, 2880))
    assertEquals(allocation.size.heapMib, 2368L)
    val exact = """{"status":"ok","cpu_cores":{"upper":2.0},"memory_mib":{"upper":640}}"""
    assertEquals(allocate(exact).size, DriverSize(2.2, 1024))
  }

  test("an answer without numbers to trust gives the static size and the reason") {
    val outside = allocate(example("valid/Prediction-out-of-range.json"))
    assertEquals((outside.source, outside.size), ("fallback", fallback))
    assert(outside.reason.get.contains("trained maximum"), outside.reason)
    assert(outside.prediction.nonEmpty)
    val unknown = allocate(example("valid/Prediction-unsupported.json"))
    assertEquals((unknown.source, unknown.size), ("fallback", fallback))
  }

  test("an answer that breaks the contract is refused") {
    for (
      text <- Seq(
        example("invalid/Prediction-ok-without-memory.json"),
        """{"status":"ok","cpu_cores":{"upper":-1},"memory_mib":{"upper":100}}""",
        """{"status":"fine"}""",
        "[]"
      )
    ) intercept[IllegalArgumentException](Prediction.parse(text))
  }

  test("the client sends the profile and reads the answer") {
    val answer = example("valid/Prediction-ok.json")
    val prediction = serving(200, answer)(new PredictorClient(_).predict(profile))
    assertEquals(prediction, Right(Prediction.parse(answer)))
  }

  test("every problem with the predictor is a reason, not an exception") {
    def reason(status: Int, answer: String, delayMs: Long = 0): String =
      serving(status, answer, delayMs)(
        new PredictorClient(_, Duration.ofMillis(300)).predict(profile)
      ).swap.toOption.get
    assert(reason(503, "no model").contains("503: no model"))
    assert(reason(200, "<html>").contains("not valid"))
    assert(reason(200, example("valid/Prediction-ok.json"), delayMs = 1500).contains("300 ms"))
    val closed = new ServerSocket(0)
    closed.close()
    val nobody = new PredictorClient(URI.create(s"http://127.0.0.1:${closed.getLocalPort}"))
    assert(nobody.predict(profile).swap.toOption.get.contains("not reachable"))
  }

  test("a job that does not fit on its nodes is refused with the shortfall") {
    val size = DriverSize(2, 1536)
    assertEquals(Allocator.shortfall(size, Node(8, 6144, drivers = 4)), None)
    val message = Allocator.shortfall(size, Node(8, 3072, drivers = 4)).get
    assert(message.contains("6144 MiB needed and 3072 MiB available"), message)
    assert(Allocator.shortfall(size, Node(6, 6144, drivers = 4)).get.contains("8.0 CPUs needed"))
  }
}
