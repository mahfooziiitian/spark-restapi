package io.github.sparkrestapi

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.StructType
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.net.URI
import java.time.Duration
import scala.util.Try

/** Live end-to-end integration test against a real, public REST API
  * (https://jsonplaceholder.typicode.com — a free fake REST API commonly used for testing/prototyping,
  * no auth required). Unlike `RestApiConnectorIntegrationSuite` (embedded JDK HTTP server), this suite
  * validates the connector against genuine network conditions: real latency, real JSON payloads, and a
  * real pagination contract (`_page`/`_limit` query params). If the endpoint is unreachable (e.g. no
  * network access in a sandboxed CI runner), all tests in this suite are skipped rather than failed. */
class LiveRestApiIntegrationSuite extends AnyFunSuite with BeforeAndAfterAll {

  private val baseUrl = "https://jsonplaceholder.typicode.com"
  private var spark: SparkSession = _
  private var apiAvailable: Boolean = false

  override def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .master("local[2]")
      .appName("spark-restapi-live-tests")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    apiAvailable = probeApi()
  }

  override def afterAll(): Unit = {
    if (spark != null) spark.stop()
  }

  private def probeApi(): Boolean = Try {
    val client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()
    val request = HttpRequest.newBuilder().uri(URI.create(s"$baseUrl/posts/1")).timeout(Duration.ofSeconds(5)).GET().build()
    client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode() == 200
  }.getOrElse(false)

  /** Skips (rather than fails) when the live API can't be reached, so this suite doesn't break
    * builds running in network-restricted environments. */
  private def withLiveApi(testName: String)(body: => Unit): Unit =
    test(testName) {
      assume(apiAvailable, s"Skipping '$testName': $baseUrl is not reachable from this environment")
      body
    }

  withLiveApi("reads posts with explicit schema from a live REST API") {
    val schema = new StructType()
      .add("userId", "int").add("id", "int").add("title", "string").add("body", "string")

    val df = spark.read.format("rest-api")
      .schema(schema)
      .option("url", s"$baseUrl/posts")
      .option("query.userId", "1")
      .load()

    val rows = df.collect()
    assert(rows.nonEmpty)
    assert(rows.forall(_.getInt(0) == 1)) // all posts belong to userId=1
  }

  withLiveApi("infers schema automatically from a live REST API") {
    val df = spark.read.format("rest-api")
      .option("url", s"$baseUrl/posts/1")
      .load()

    val row = df.collect().head
    assert(df.schema.fieldNames.toSet == Set("userId", "id", "title", "body"))
    assert(row.getAs[Int]("id") == 1)
  }

  withLiveApi("paginates real /comments endpoint using page/pageSize params") {
    val schema = new StructType().add("id", "int").add("postId", "int").add("email", "string")

    val df = spark.read.format("rest-api")
      .schema(schema)
      .option("url", s"$baseUrl/comments")
      .option("pagination.type", "page")
      .option("pagination.param.page", "_page")
      .option("pagination.param.limit", "_limit")
      .option("pagination.limit", "20")
      .option("pagination.maxPages", "3") // cap to keep the test fast; verifies multi-page fetch works
      .load()

    val ids = df.collect().map(_.getInt(0))
    assert(ids.length == 60) // 3 pages x 20 records, proving pagination advanced correctly
    assert(ids.distinct.length == 60) // no duplicate records across pages
  }

  withLiveApi("writes a new resource via POST to a live REST API") {
    val valSpark = spark
    import valSpark.implicits._
    val df = Seq(("foo", "bar", 1)).toDF("title", "body", "userId")

    // jsonplaceholder fakes persistence: it always returns 201 with the echoed body + a new id,
    // without actually storing anything server-side, so this is safe to run repeatedly.
    df.write.format("rest-api")
      .option("url", s"$baseUrl/posts")
      .option("method", "POST")
      .mode("append")
      .save()
  }
}
