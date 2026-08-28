package io.github.sparkrestapi.examples

import org.apache.spark.sql.SparkSession

/** Demonstrates schema inference (no `.schema(...)` call: the connector samples the endpoint
  * and infers a `StructType`) combined with `page`/`pageSize` pagination against a real,
  * multi-thousand-record public endpoint.
  *
  * Run with: sbt "examples/runMain io.github.sparkrestapi.examples.ReadPaginationExample"
  */
object ReadPaginationExample {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("spark-restapi-read-pagination-example")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .getOrCreate()

    val df = spark.read.format("rest-api")
      // no .schema(...) here -> inferred automatically from the first page of results
      .option("url", "https://jsonplaceholder.typicode.com/comments")
      .option("pagination.type", "page")
      .option("pagination.param.page", "_page")
      .option("pagination.param.limit", "_limit")
      .option("pagination.limit", "50")
      .option("pagination.maxPages", "4") // cap at 4 pages (200 records) to keep the demo quick
      .load()

    println("Inferred schema:")
    df.printSchema()

    println(s"Fetched ${df.count()} comments across up to 4 pages")
    df.select("id", "postId", "email").show(10, truncate = false)

    spark.stop()
  }
}
