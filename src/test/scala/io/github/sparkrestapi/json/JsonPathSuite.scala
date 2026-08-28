package io.github.sparkrestapi.json

import org.scalatest.funsuite.AnyFunSuite

class JsonPathSuite extends AnyFunSuite {

  test("root path returns whole document") {
    val node = JsonPath.parse("""{"a":1}""")
    assert(JsonPath.select(node, "$") eq node)
  }

  test("nested field path") {
    val node = JsonPath.parse("""{"meta":{"next_cursor":"abc123"}}""")
    assert(JsonPath.selectText(node, "$.meta.next_cursor").contains("abc123"))
  }

  test("array records via dataPath") {
    val node = JsonPath.parse("""{"data":{"items":[{"id":1},{"id":2},{"id":3}]}}""")
    val records = JsonPath.selectRecords(node, "$.data.items")
    assert(records.size == 3)
    assert(records.map(_.get("id").asInt()) == Seq(1, 2, 3))
  }

  test("single object treated as one record when dataPath resolves to an object") {
    val node = JsonPath.parse("""{"id": 1, "name": "x"}""")
    val records = JsonPath.selectRecords(node, "$")
    assert(records.size == 1)
  }

  test("missing path yields no records") {
    val node = JsonPath.parse("""{"a":1}""")
    assert(JsonPath.selectRecords(node, "$.missing.path").isEmpty)
    assert(JsonPath.selectText(node, "$.missing").isEmpty)
  }

  test("boolean selection") {
    val node = JsonPath.parse("""{"meta":{"hasMore": false}}""")
    assert(JsonPath.selectBoolean(node, "$.meta.hasMore").contains(false))
  }

  test("indexed array access") {
    val node = JsonPath.parse("""{"items":[{"id":10},{"id":20}]}""")
    assert(JsonPath.select(node, "$.items[1].id").asInt() == 20)
  }
}
