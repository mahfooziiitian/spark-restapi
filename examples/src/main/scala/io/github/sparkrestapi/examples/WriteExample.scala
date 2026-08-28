package io.github.sparkrestapi.examples

import org.apache.spark.sql.SparkSession

/** Demonstrates the write path: each DataFrame row is POSTed as an individual JSON request, with
  * `{field}` placeholders in the URL substituted from the row's own values (handy for RESTful
  * per-record endpoints such as `PUT /users/{id}`). JSONPlaceholder fakes persistence (it always
  * responds 201 with an echo + a fabricated id, without actually storing anything), so this is
  * safe to run repeatedly against the real public endpoint.
  *
  * Run with: sbt "examples/runMain io.github.sparkrestapi.examples.WriteExample"
  */
object WriteExample {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("spark-restapi-write-example")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    import spark.implicits._

    val posts = Seq(
      ("Hello from Spark", "Written via the rest-api Data Source", 1),
      ("Distributed writes", "Each partition writes independently", 1)
    ).toDF("title", "body", "userId")

    posts.write.format("rest-api")
      .option("url", "https://jsonplaceholder.typicode.com/posts")
      .option("method", "POST")
      .mode("append")
      .save()

    println(s"Wrote ${posts.count()} records to https://jsonplaceholder.typicode.com/posts")

    // Batched write example (sends all rows of a partition as one JSON array request):
    //   .option("write.batchSize", "500")
    //   .option("write.bodyPath", "$.data")  // -> {"data": [ {...}, {...} ]}

    spark.stop()
  }
}
