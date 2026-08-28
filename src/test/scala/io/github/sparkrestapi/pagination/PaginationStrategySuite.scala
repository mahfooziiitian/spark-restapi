package io.github.sparkrestapi.pagination

import io.github.sparkrestapi.client.RestApiResponse
import io.github.sparkrestapi.json.JsonPath
import org.scalatest.funsuite.AnyFunSuite

class PaginationStrategySuite extends AnyFunSuite {

  private val emptyResponse = RestApiResponse(200, Map.empty, "{}")

  test("NoPagination is always done after the first page") {
    val state = NoPagination.initialState
    val next = NoPagination.nextState(state, emptyResponse, JsonPath.parse("{}"), recordsInPage = 5)
    assert(next.done)
  }

  test("OffsetLimitPagination advances offset while page is full") {
    val strategy = OffsetLimitPagination("offset", "limit", limit = 10, maxPages = 100)
    val s0 = strategy.initialState
    assert(s0.extraParams("offset") == "0")
    val s1 = strategy.nextState(s0, emptyResponse, JsonPath.parse("{}"), recordsInPage = 10)
    assert(!s1.done)
    assert(s1.extraParams("offset") == "10")
    val s2 = strategy.nextState(s1, emptyResponse, JsonPath.parse("{}"), recordsInPage = 3)
    assert(s2.done) // short page => no more data
  }

  test("OffsetLimitPagination respects maxPages") {
    val strategy = OffsetLimitPagination("offset", "limit", limit = 10, maxPages = 1)
    val s0 = strategy.initialState
    val s1 = strategy.nextState(s0, emptyResponse, JsonPath.parse("{}"), recordsInPage = 10)
    assert(s1.done)
  }

  test("PageNumberPagination increments page number") {
    val strategy = PageNumberPagination("page", startPage = 1, "size", pageSize = 20, maxPages = 100)
    val s0 = strategy.initialState
    assert(s0.extraParams("page") == "1")
    val s1 = strategy.nextState(s0, emptyResponse, JsonPath.parse("{}"), recordsInPage = 20)
    assert(s1.extraParams("page") == "2")
  }

  test("CursorPagination follows cursor in response body") {
    val strategy = CursorPagination("cursor", "$.meta.next", maxPages = 100)
    val s0 = strategy.initialState
    val body1 = JsonPath.parse("""{"meta":{"next":"tok1"}}""")
    val s1 = strategy.nextState(s0, emptyResponse, body1, recordsInPage = 5)
    assert(!s1.done)
    assert(s1.extraParams("cursor") == "tok1")
    val bodyEnd = JsonPath.parse("""{"meta":{}}""")
    val s2 = strategy.nextState(s1, emptyResponse, bodyEnd, recordsInPage = 5)
    assert(s2.done)
  }

  test("LinkHeaderPagination follows rel=next Link header") {
    val strategy = LinkHeaderPagination("next", maxPages = 100)
    val s0 = strategy.initialState
    val withNext = RestApiResponse(200, Map("Link" -> Seq("<https://api.example.com/page2>; rel=\"next\"")), "{}")
    val s1 = strategy.nextState(s0, withNext, JsonPath.parse("{}"), recordsInPage = 5)
    assert(!s1.done)
    assert(s1.nextUrl.contains("https://api.example.com/page2"))
    val noNext = RestApiResponse(200, Map.empty, "{}")
    val s2 = strategy.nextState(s1, noNext, JsonPath.parse("{}"), recordsInPage = 5)
    assert(s2.done)
  }
}
