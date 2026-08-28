package io.github.sparkrestapi.pagination

import com.fasterxml.jackson.databind.JsonNode
import io.github.sparkrestapi.client.RestApiResponse
import io.github.sparkrestapi.json.JsonPath
import io.github.sparkrestapi.options.RestApiOptions

/** Immutable cursor describing "where we are" in a paginated request sequence. `extraParams`
  * are merged into the query string of the next request; `nextUrl`, when set, fully overrides
  * the endpoint URL for the next request (used by link-header pagination). */
case class PageState(pageIndex: Int, extraParams: Map[String, String], nextUrl: Option[String] = None, done: Boolean = false)

/** Pluggable pagination strategy. Implementations are Serializable so they can be captured in a
  * closure and shipped to executors alongside the rest of the partition reader state.
  */
trait PaginationStrategy extends Serializable {
  def initialState: PageState

  /** Given the state used for the request just executed and the parsed response, compute the
    * state for the next request, or a state with `done = true` if there is no more data. */
  def nextState(current: PageState, response: RestApiResponse, body: JsonNode, recordsInPage: Int): PageState
}

object PaginationStrategy {
  def fromOptions(opts: RestApiOptions): PaginationStrategy = opts.paginationType match {
    case "none"   => NoPagination
    case "offset" => OffsetLimitPagination(opts.paginationOffsetParam, opts.paginationLimitParam, opts.paginationLimit, opts.paginationMaxPages)
    case "page"   => PageNumberPagination(opts.paginationPageParam, opts.paginationStartPage, opts.paginationLimitParam, opts.paginationLimit, opts.paginationMaxPages)
    case "cursor" => CursorPagination(opts.paginationCursorParam, opts.paginationCursorPath, opts.paginationMaxPages)
    case "link-header" => LinkHeaderPagination(opts.paginationLinkRel, opts.paginationMaxPages)
    case other    => throw new IllegalArgumentException(s"Unsupported pagination.type: $other")
  }
}

/** Single request, no pagination. */
object NoPagination extends PaginationStrategy {
  override def initialState: PageState = PageState(0, Map.empty)
  override def nextState(current: PageState, response: RestApiResponse, body: JsonNode, recordsInPage: Int): PageState =
    current.copy(done = true)
}

/** `offset`/`limit` style pagination. Stops when a page returns fewer than `limit` records. */
case class OffsetLimitPagination(offsetParam: String, limitParam: String, limit: Int, maxPages: Int) extends PaginationStrategy {
  override def initialState: PageState = PageState(0, Map(offsetParam -> "0", limitParam -> limit.toString))
  override def nextState(current: PageState, response: RestApiResponse, body: JsonNode, recordsInPage: Int): PageState = {
    val nextPage = current.pageIndex + 1
    if (recordsInPage < limit || nextPage >= maxPages) current.copy(done = true)
    else {
      val nextOffset = current.extraParams(offsetParam).toInt + limit
      PageState(nextPage, Map(offsetParam -> nextOffset.toString, limitParam -> limit.toString))
    }
  }
}

/** `page`/`pageSize` style pagination. Stops when a page returns fewer than `pageSize` records. */
case class PageNumberPagination(pageParam: String, startPage: Int, sizeParam: String, pageSize: Int, maxPages: Int) extends PaginationStrategy {
  override def initialState: PageState = PageState(0, Map(pageParam -> startPage.toString, sizeParam -> pageSize.toString))
  override def nextState(current: PageState, response: RestApiResponse, body: JsonNode, recordsInPage: Int): PageState = {
    val nextPage = current.pageIndex + 1
    if (recordsInPage < pageSize || nextPage >= maxPages) current.copy(done = true)
    else {
      val currentPageNum = current.extraParams(pageParam).toInt
      PageState(nextPage, Map(pageParam -> (currentPageNum + 1).toString, sizeParam -> pageSize.toString))
    }
  }
}

/** Cursor-based pagination: the next cursor value is read out of the response body at `cursorPath`
  * and sent back as `cursorParam` on the following request. Stops when no cursor is present. */
case class CursorPagination(cursorParam: String, cursorPath: String, maxPages: Int) extends PaginationStrategy {
  override def initialState: PageState = PageState(0, Map.empty)
  override def nextState(current: PageState, response: RestApiResponse, body: JsonNode, recordsInPage: Int): PageState = {
    val nextPage = current.pageIndex + 1
    if (nextPage >= maxPages) current.copy(done = true)
    else JsonPath.selectText(body, cursorPath) match {
      case Some(cursor) if cursor.nonEmpty => PageState(nextPage, Map(cursorParam -> cursor))
      case _ => current.copy(done = true)
    }
  }
}

/** RFC 5988 `Link` header pagination (e.g. GitHub API style): `Link: <url>; rel="next"`. */
case class LinkHeaderPagination(rel: String, maxPages: Int) extends PaginationStrategy {
  override def initialState: PageState = PageState(0, Map.empty)
  private val linkPattern = "<([^>]+)>\\s*;\\s*rel=\"?([a-zA-Z]+)\"?".r

  override def nextState(current: PageState, response: RestApiResponse, body: JsonNode, recordsInPage: Int): PageState = {
    val nextPage = current.pageIndex + 1
    if (nextPage >= maxPages) current.copy(done = true)
    else {
      val linkHeader = response.headers.getOrElse("Link", response.headers.getOrElse("link", Nil)).headOption
      val next = linkHeader.flatMap { header =>
        linkPattern.findAllMatchIn(header).find(_.group(2).equalsIgnoreCase(rel)).map(_.group(1))
      }
      next match {
        case Some(url) => PageState(nextPage, Map.empty, nextUrl = Some(url))
        case None      => current.copy(done = true)
      }
    }
  }
}
