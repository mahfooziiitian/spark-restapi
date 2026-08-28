package io.github.sparkrestapi.examples

import com.sun.net.httpserver.HttpServer
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.StructType

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets

/** Demonstrates incremental ingestion: the `incremental.column` option participates in ordinary
  * Spark filter pushdown (`SupportsPushDownFilters`), so a ".filter($"updated_at" > lastRunValue)"
  * clause is automatically translated into a `since=...` request parameter - no custom API beyond
  * standard DataFrame filtering is needed.
  *
  * Runs against a tiny embedded HTTP server (rather than a public API) so the demo is
  * self-contained, deterministic, and works fully offline.
  *
  * Run with: sbt "examples/runMain io.github.sparkrestapi.examples.IncrementalIngestionExample"
  */
object IncrementalIngestionExample {

  def main(args: Array[String]): Unit = {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/orders", exchange => {
      val query = Option(exchange.getRequestURI.getQuery).getOrElse("")
      println(s"  [server] received request: ${exchange.getRequestURI}")
      // A real API would filter server-side using the "since" param; here we just show it arrived.
      val body =
        if (query.contains("since=2024-06-01"))
          """[{"id":3,"status":"shipped","updated_at":"2024-06-02"},{"id":4,"status":"shipped","updated_at":"2024-06-03"}]"""
        else
          """[{"id":1,"status":"placed","updated_at":"2024-01-01"},{"id":2,"status":"shipped","updated_at":"2024-05-15"},
            |{"id":3,"status":"shipped","updated_at":"2024-06-02"},{"id":4,"status":"shipped","updated_at":"2024-06-03"}]""".stripMargin
      val bytes = body.getBytes(StandardCharsets.UTF_8)
      exchange.getResponseHeaders.add("Content-Type", "application/json")
      exchange.sendResponseHeaders(200, bytes.length)
      val os = exchange.getResponseBody
      try os.write(bytes) finally os.close()
    })
    server.start()
    val baseUrl = s"http://127.0.0.1:${server.getAddress.getPort}"

    val spark = SparkSession.builder()
      .appName("spark-restapi-incremental-example")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    import spark.implicits._

    val schema = new StructType().add("id", "int").add("status", "string").add("updated_at", "string")

    println("--- Full load (no filter pushed down) ---")
    val fullLoad = spark.read.format("rest-api")
      .schema(schema)
      .option("url", s"$baseUrl/orders")
      .option("incremental.column", "updated_at")
      .option("incremental.param", "since")
      .load()
    fullLoad.show(truncate = false)

    println("--- Incremental load: filter pushed down as 'since=2024-06-01' ---")
    val incrementalLoad = spark.read.format("rest-api")
      .schema(schema)
      .option("url", s"$baseUrl/orders")
      .option("incremental.column", "updated_at")
      .option("incremental.param", "since")
      .load()
      .filter($"updated_at" > "2024-06-01")
    incrementalLoad.show(truncate = false)

    // In a real batch job you'd persist the new high-water-mark for the next run, e.g.:
    //   import io.github.sparkrestapi.incremental.IncrementalStateStore
    //   val newHighWaterMark = incrementalLoad.agg(max("updated_at")).head().getString(0)
    //   IncrementalStateStore.write("s3://bucket/state/orders.txt", newHighWaterMark, spark.sparkContext.hadoopConfiguration)
    // and read it back at the start of the next run to build the filter automatically:
    //   val since = IncrementalStateStore.read("s3://bucket/state/orders.txt", spark.sparkContext.hadoopConfiguration)

    spark.stop()
    server.stop(0)
  }
}
