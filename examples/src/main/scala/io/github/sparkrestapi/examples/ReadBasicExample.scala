package io.github.sparkrestapi.examples

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.StructType

/** Reads posts for a specific user from the free public JSONPlaceholder API
  * (https://jsonplaceholder.typicode.com) using an explicit schema and a static query parameter.
  *
  * Run with: sbt "examples/runMain io.github.sparkrestapi.examples.ReadBasicExample"
  */
object ReadBasicExample {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("spark-restapi-read-basic-example")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .getOrCreate()

    val schema = new StructType()
      .add("userId", "int")
      .add("id", "int")
      .add("title", "string")
      .add("body", "string")

    val df = spark.read.format("rest-api")
      .schema(schema)
      .option("url", "https://jsonplaceholder.typicode.com/posts")
      .option("query.userId", "1") // -> GET /posts?userId=1
      .load()

    println(s"Fetched ${df.count()} posts for userId=1")
    df.select("id", "title").show(truncate = false)

    spark.stop()
  }
}
