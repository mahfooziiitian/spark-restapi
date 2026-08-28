package io.github.sparkrestapi

import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite

import java.util.concurrent.atomic.AtomicInteger

class RestApiConnectorIntegrationSuite extends AnyFunSuite with BeforeAndAfterAll with BeforeAndAfterEach {

  private var spark: SparkSession = _
  private var server: TestHttpServer = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .master("local[2]")
      .appName("spark-restapi-tests")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
  }

  override def afterAll(): Unit = {
    if (spark != null) spark.stop()
  }

  override def beforeEach(): Unit = {
    server = new TestHttpServer()
  }

  override def afterEach(): Unit = {
    if (server != null) server.stop()
  }

  test("reads a single page of records with an explicit schema") {
    server.handle("/items") { _ =>
      (200, """[{"id":1,"name":"a"},{"id":2,"name":"b"}]""")
    }
    server.start()

    val schema = new org.apache.spark.sql.types.StructType()
      .add("id", "int").add("name", "string")

    val df = spark.read.format("rest-api")
      .schema(schema)
      .option("url", s"${server.baseUrl}/items")
      .load()

    val rows = df.collect().map(r => (r.getInt(0), r.getString(1))).toSet
    assert(rows == Set((1, "a"), (2, "b")))
  }

  test("paginates using offset/limit until a short page is returned") {
    val callCount = new AtomicInteger(0)
    server.handle("/paged") { exchange =>
      val query = Option(exchange.getRequestURI.getQuery).getOrElse("")
      val params = query.split("&").filter(_.nonEmpty).map(_.split("=")).map(a => a(0) -> a(1)).toMap
      val offset = params.getOrElse("offset", "0").toInt
      callCount.incrementAndGet()
      if (offset == 0) (200, (1 to 2).map(i => s"""{"id":$i}""").mkString("[", ",", "]"))
      else (200, """[{"id":3}]""") // short page => stop
    }
    server.start()

    val schema = new org.apache.spark.sql.types.StructType().add("id", "int")
    val df = spark.read.format("rest-api")
      .schema(schema)
      .option("url", s"${server.baseUrl}/paged")
      .option("pagination.type", "offset")
      .option("pagination.param.offset", "offset")
      .option("pagination.param.limit", "limit")
      .option("pagination.limit", "2")
      .load()

    val ids = df.collect().map(_.getInt(0)).sorted
    assert(ids sameElements Array(1, 2, 3))
    assert(callCount.get() == 2)
  }

  test("sends bearer token auth header") {
    server.handle("/secure") { exchange =>
      val auth = exchange.getRequestHeaders.getFirst("Authorization")
      if (auth == "Bearer secret-token") (200, """[{"id":1}]""") else (401, """{"error":"unauthorized"}""")
    }
    server.start()

    val schema = new org.apache.spark.sql.types.StructType().add("id", "int")
    val df = spark.read.format("rest-api")
      .schema(schema)
      .option("url", s"${server.baseUrl}/secure")
      .option("auth.type", "bearer")
      .option("auth.token", "secret-token")
      .load()

    assert(df.collect().length == 1)
  }

  test("retries on 500 and eventually succeeds") {
    val attempts = new AtomicInteger(0)
    server.handle("/flaky") { _ =>
      val n = attempts.incrementAndGet()
      if (n < 3) (500, """{"error":"server error"}""") else (200, """[{"id":42}]""")
    }
    server.start()

    val schema = new org.apache.spark.sql.types.StructType().add("id", "int")
    val df = spark.read.format("rest-api")
      .schema(schema)
      .option("url", s"${server.baseUrl}/flaky")
      .option("retry.maxRetries", "5")
      .option("retry.backoffMs", "10")
      .load()

    assert(df.collect().map(_.getInt(0)).toSeq == Seq(42))
    assert(attempts.get() == 3)
  }

  test("incremental column filter is pushed down as the 'since' query param") {
    server.handle("/orders") { exchange =>
      val query = Option(exchange.getRequestURI.getQuery).getOrElse("")
      assert(query.contains("since=2024-01-01"), s"expected since param in query: $query")
      (200, """[{"id":1,"updated_at":"2024-01-02"}]""")
    }
    server.start()

    val schema = new org.apache.spark.sql.types.StructType().add("id", "int").add("updated_at", "string")
    val df = spark.read.format("rest-api")
      .schema(schema)
      .option("url", s"${server.baseUrl}/orders")
      .option("incremental.column", "updated_at")
      .option("incremental.param", "since")
      .load()
      .filter(org.apache.spark.sql.functions.col("updated_at") > "2024-01-01")

    assert(df.collect().length == 1)
  }

  test("writes rows as individual POST requests with URL templating") {
    server.handle("/users") { exchange =>
      (201, """{"status":"ok"}""")
    }
    server.start()

    val ss = spark; import ss.implicits._
    val df = Seq((1, "alice"), (2, "bob")).toDF("id", "name")

    df.write.format("rest-api")
      .option("url", s"${server.baseUrl}/users/{id}")
      .option("method", "POST")
      .mode("append")
      .save()

    assert(server.receivedRequests.size == 2)
    assert(server.receivedRequests.forall(_.method == "POST"))
    val uris = server.receivedRequests.map(_.uri).toSet
    assert(uris == Set("/users/1", "/users/2"))
  }

  test("writes rows in batches wrapped under bodyPath") {
    server.handle("/bulk") { _ => (200, """{"status":"ok"}""") }
    server.start()

    val ss = spark; import ss.implicits._
    val df = Seq((1, "alice"), (2, "bob"), (3, "carol")).toDF("id", "name").coalesce(1)

    df.write.format("rest-api")
      .option("url", s"${server.baseUrl}/bulk")
      .option("method", "POST")
      .option("write.batchSize", "10")
      .option("write.bodyPath", "$.data")
      .mode("append")
      .save()

    assert(server.receivedRequests.size == 1)
    val body = server.receivedRequests.head.body
    assert(body.contains("\"data\""))
    assert(body.contains("alice") && body.contains("bob") && body.contains("carol"))
  }
}
