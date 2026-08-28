package io.github.sparkrestapi.examples

import com.sun.net.httpserver.HttpServer
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.StructType

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicInteger

/** Demonstrates retry-with-backoff (a flaky endpoint that fails twice with HTTP 500 before
  * succeeding) and rate limiting (`rateLimit.requestsPerSecond` caps outbound request throughput).
  * Runs against a tiny embedded HTTP server so the demo is deterministic and fully offline.
  *
  * Run with: sbt "examples/runMain io.github.sparkrestapi.examples.RetryAndRateLimitExample"
  */
object RetryAndRateLimitExample {

  def main(args: Array[String]): Unit = {
    val attempts = new AtomicInteger(0)
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/flaky", exchange => {
      val n = attempts.incrementAndGet()
      val (status, body) =
        if (n <= 2) (500, s"""{"error":"transient failure #$n"}""")
        else (200, """[{"id":1,"value":"ok"}]""")
      println(s"  [server] request #$n -> HTTP $status")
      val bytes = body.getBytes(StandardCharsets.UTF_8)
      exchange.getResponseHeaders.add("Content-Type", "application/json")
      exchange.sendResponseHeaders(status, bytes.length)
      val os = exchange.getResponseBody
      try os.write(bytes) finally os.close()
    })
    server.start()
    val baseUrl = s"http://127.0.0.1:${server.getAddress.getPort}"

    val spark = SparkSession.builder()
      .appName("spark-restapi-retry-example")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .getOrCreate()

    val schema = new StructType().add("id", "int").add("value", "string")

    println("--- Reading from a flaky endpoint (fails twice, then succeeds) ---")
    val df = spark.read.format("rest-api")
      .schema(schema)
      .option("url", s"$baseUrl/flaky")
      .option("retry.maxRetries", "5")
      .option("retry.backoffMs", "200")
      .option("retry.backoffMultiplier", "2.0")
      .option("retry.statusCodes", "500,502,503,504")
      // Cap outbound request throughput; useful when the target API enforces a quota.
      .option("rateLimit.requestsPerSecond", "5")
      .load()

    df.show(truncate = false)
    println(s"Server saw ${attempts.get()} attempts before the request succeeded (expected 3)")

    spark.stop()
    server.stop(0)
  }
}
