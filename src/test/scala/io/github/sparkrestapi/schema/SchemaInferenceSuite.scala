package io.github.sparkrestapi.schema

import io.github.sparkrestapi.json.JsonPath
import org.apache.spark.sql.types._
import org.scalatest.funsuite.AnyFunSuite

class SchemaInferenceSuite extends AnyFunSuite {

  test("infers simple flat schema") {
    val records = Seq(JsonPath.parse("""{"id": 1, "name": "alice", "active": true}"""))
    val schema = SchemaInference.inferFromRecords(records)
    assert(schema("id").dataType == IntegerType)
    assert(schema("name").dataType == StringType)
    assert(schema("active").dataType == BooleanType)
  }

  test("widens integer to long/double across sample records") {
    val records = Seq(
      JsonPath.parse("""{"amount": 1}"""),
      JsonPath.parse("""{"amount": 99999999999}"""),
      JsonPath.parse("""{"amount": 1.5}""")
    )
    val schema = SchemaInference.inferFromRecords(records)
    assert(schema("amount").dataType == DoubleType)
  }

  test("infers nested struct and array types") {
    val records = Seq(JsonPath.parse("""{"tags": ["a","b"], "address": {"city": "NYC", "zip": 10001}}"""))
    val schema = SchemaInference.inferFromRecords(records)
    assert(schema("tags").dataType == ArrayType(StringType, containsNull = true))
    val address = schema("address").dataType.asInstanceOf[StructType]
    assert(address("city").dataType == StringType)
    assert(address("zip").dataType == IntegerType)
  }

  test("merges fields present in only some records") {
    val records = Seq(
      JsonPath.parse("""{"a": 1}"""),
      JsonPath.parse("""{"b": "x"}""")
    )
    val schema = SchemaInference.inferFromRecords(records)
    assert(schema.fieldNames.toSet == Set("a", "b"))
  }

  test("empty input yields empty schema") {
    assert(SchemaInference.inferFromRecords(Seq.empty).fields.isEmpty)
  }
}
