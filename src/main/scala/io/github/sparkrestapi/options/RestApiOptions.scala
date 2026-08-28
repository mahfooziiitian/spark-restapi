package io.github.sparkrestapi.options

import org.apache.spark.sql.util.CaseInsensitiveStringMap

import scala.jdk.CollectionConverters._

/** Strongly typed view over the raw options passed by Spark (`.option(...)` calls / table
  * properties). Centralizes all configuration keys supported by the REST API data source so the
  * rest of the codebase never has to parse raw strings.
  *
  * Fixed option names (e.g. `url`, `auth.type`, `pagination.limit`) are matched case-insensitively,
  * matching Spark's own `CaseInsensitiveStringMap` semantics. Dynamic, prefix-based options whose
  * suffix is meaningful to the target API — `headers.<Name>` and `query.<Name>` — preserve the
  * original casing of that suffix, since HTTP header names and query parameter names are often
  * case-sensitive to the server (e.g. `query.userId` must be sent as `userId`, not `userid`).
  */
case class RestApiOptions(props: Map[String, String]) extends Serializable {

  private def get(key: String): Option[String] = props.find(_._1.equalsIgnoreCase(key)).map(_._2)
  private def getOrElse(key: String, default: String): String = get(key).getOrElse(default)
  private def getInt(key: String, default: Int): Int = get(key).map(_.toInt).getOrElse(default)
  private def getLong(key: String, default: Long): Long = get(key).map(_.toLong).getOrElse(default)
  private def getDouble(key: String, default: Double): Double = get(key).map(_.toDouble).getOrElse(default)
  private def getBoolean(key: String, default: Boolean): Boolean = get(key).map(_.toBoolean).getOrElse(default)

  /** Returns entries whose key case-insensitively starts with `prefix`, keyed by the
    * original-case remainder of the key (i.e. everything after the prefix). */
  private def withPrefix(prefix: String): Map[String, String] =
    props.collect { case (k, v) if k.length > prefix.length && k.substring(0, prefix.length).equalsIgnoreCase(prefix) =>
      k.substring(prefix.length) -> v
    }

  // ---- Endpoint ----
  def url: String = get("url").getOrElse(
    throw new IllegalArgumentException("Option 'url' is required, e.g. .option(\"url\", \"https://api.example.com/v1/items\")"))
  def method: String = getOrElse("method", "GET").toUpperCase
  def dataPath: String = getOrElse("dataPath", "$") // JSON path to the array/object of records in the response body
  def timeoutConnectMs: Long = getLong("timeout.connectMs", 10000L)
  def timeoutReadMs: Long = getLong("timeout.readMs", 30000L)
  def headers: Map[String, String] = withPrefix("headers.")
  def queryParams: Map[String, String] = withPrefix("query.")

  // ---- Auth ----
  def authType: String = getOrElse("auth.type", "none").toLowerCase
  def authUsername: Option[String] = get("auth.username")
  def authPassword: Option[String] = get("auth.password")
  def authToken: Option[String] = get("auth.token")
  def authApiKeyHeader: String = getOrElse("auth.apikeyheader", "X-Api-Key")
  def authApiKeyValue: Option[String] = get("auth.apikeyvalue")
  def authApiKeyParam: Option[String] = get("auth.apikeyparam") // alt: pass api key as query param instead of header
  def authTokenUrl: Option[String] = get("auth.tokenurl")
  def authClientId: Option[String] = get("auth.clientid")
  def authClientSecret: Option[String] = get("auth.clientsecret")
  def authScope: Option[String] = get("auth.scope")

  // ---- Pagination ----
  def paginationType: String = getOrElse("pagination.type", "none").toLowerCase
  def paginationOffsetParam: String = getOrElse("pagination.param.offset", "offset")
  def paginationLimitParam: String = getOrElse("pagination.param.limit", "limit")
  def paginationLimit: Int = getInt("pagination.limit", 100)
  def paginationPageParam: String = getOrElse("pagination.param.page", "page")
  def paginationStartPage: Int = getInt("pagination.startPage", 1)
  def paginationCursorParam: String = getOrElse("pagination.param.cursor", "cursor")
  def paginationCursorPath: String = getOrElse("pagination.cursor.jsonPath", "$.meta.next_cursor")
  def paginationHasMorePath: Option[String] = get("pagination.hasMore.jsonPath")
  def paginationLinkRel: String = getOrElse("pagination.linkRel", "next")
  def paginationMaxPages: Int = getInt("pagination.maxPages", Int.MaxValue)

  // ---- Retry ----
  def retryMaxRetries: Int = getInt("retry.maxRetries", 3)
  def retryBackoffMs: Long = getLong("retry.backoffMs", 500L)
  def retryBackoffMultiplier: Double = getDouble("retry.backoffMultiplier", 2.0)
  def retryMaxBackoffMs: Long = getLong("retry.maxBackoffMs", 30000L)
  def retryStatusCodes: Set[Int] =
    getOrElse("retry.statusCodes", "429,500,502,503,504").split(",").map(_.trim.toInt).toSet

  // ---- Rate limiting ----
  def rateLimitRequestsPerSecond: Double = getDouble("rateLimit.requestsPerSecond", 0.0) // 0 = disabled

  // ---- Partitioning (distributed execution) ----
  // Comma separated values, one per Spark partition. Each value is substituted into the URL wherever
  // "{partition}" appears (or sent as a query param named by partitions.param) so N partitions can be
  // fetched concurrently by different executors/tasks.
  def partitionValues: Seq[String] = get("partitions.values").map(_.split(",").map(_.trim).toSeq).getOrElse(Seq.empty)
  def partitionParam: Option[String] = get("partitions.param")
  def partitionCount: Int = getInt("partitions.num", 1)

  // ---- Incremental ingestion ----
  def incrementalColumn: Option[String] = get("incremental.column")
  def incrementalParam: String = getOrElse("incremental.param", "since")
  def incrementalStart: Option[String] = get("incremental.start")
  def incrementalStateStore: Option[String] = get("incremental.stateStore")

  // ---- Write ----
  def writeBatchSize: Int = getInt("write.batchSize", 1)
  def writeBodyPath: String = getOrElse("write.bodyPath", "$") // json path to wrap outgoing records under, e.g. "$.data"
}

object RestApiOptions {
  def apply(map: CaseInsensitiveStringMap): RestApiOptions =
    RestApiOptions(map.asCaseSensitiveMap().asScala.toMap)

  def fromRawMap(raw: Map[String, String]): RestApiOptions = RestApiOptions(raw)
}
