package io.github.sparkrestapi.examples

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.StructType

/** Demonstrates bearer-token authentication against https://httpbin.org/bearer, which echoes
  * back `{"authenticated": true, "token": "..."}` only when a valid `Authorization: Bearer <token>`
  * header is present (and 401s otherwise) - a convenient public endpoint for exercising auth
  * wiring without needing a real protected API.
  *
  * Run with: sbt "examples/runMain io.github.sparkrestapi.examples.ReadAuthExample"
  */
object ReadAuthExample {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("spark-restapi-read-auth-example")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .getOrCreate()

    val schema = new StructType().add("authenticated", "boolean").add("token", "string")

    val df = spark.read.format("rest-api")
      .schema(schema)
      .option("url", "https://httpbin.org/bearer")
      .option("auth.type", "bearer")
      .option("auth.token", "demo-token-12345")
      .load()

    df.show(truncate = false)

    // Other supported auth.type values (see README for the full option list):
    //   .option("auth.type", "basic").option("auth.username", "u").option("auth.password", "p")
    //   .option("auth.type", "apikey").option("auth.apiKeyHeader", "X-Api-Key").option("auth.apiKeyValue", "...")
    //   .option("auth.type", "oauth2").option("auth.tokenUrl", "...").option("auth.clientId", "...").option("auth.clientSecret", "...")

    spark.stop()
  }
}
