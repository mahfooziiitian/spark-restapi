package io.github.sparkrestapi.read

import io.github.sparkrestapi.auth.AuthProvider
import io.github.sparkrestapi.client.RestApiClient
import io.github.sparkrestapi.json.JsonPath
import io.github.sparkrestapi.options.RestApiOptions
import io.github.sparkrestapi.pagination.{PageState, PaginationStrategy}
import io.github.sparkrestapi.schema.JsonRowConverter
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.read.PartitionReader
import org.apache.spark.sql.types.StructType

import scala.collection.mutable

/** Reads a single partition of a REST API source: repeatedly issues (rate-limited, retried) HTTP
  * requests according to the configured `PaginationStrategy` until it signals there is no more
  * data, converting each page's records into `InternalRow`s along the way. */
class RestApiPartitionReader(schema: StructType, options: RestApiOptions, partition: RestApiInputPartition)
    extends PartitionReader[InternalRow] {

  private val auth = AuthProvider.fromOptions(options)
  private val client = new RestApiClient(options, auth)
  private val pagination = PaginationStrategy.fromOptions(options)

  private val baseUrl: String = partition.partitionValue match {
    case Some(v) if options.url.contains("{partition}") => options.url.replace("{partition}", v)
    case _ => options.url
  }
  private val partitionQueryParam: Map[String, String] =
    (options.partitionParam, partition.partitionValue) match {
      case (Some(p), Some(v)) => Map(p -> v)
      case _ => Map.empty
    }
  private val incrementalQueryParam: Map[String, String] =
    partition.sinceValue.map(v => options.incrementalParam -> v).toMap

  private var state: PageState = pagination.initialState
  private var buffer: mutable.Queue[InternalRow] = mutable.Queue.empty
  private var current: InternalRow = _
  private var finished = false
  private var fetchedFirstPage = false

  private def fetchNextPage(): Unit = {
    val url = state.nextUrl.getOrElse(baseUrl)
    val params = options.queryParams ++ partitionQueryParam ++ incrementalQueryParam ++ state.extraParams
    val response = client.execute(url, options.method, params)
    val json = JsonPath.parse(response.body)
    val records = JsonPath.selectRecords(json, options.dataPath)
    records.foreach(r => buffer.enqueue(JsonRowConverter.toInternalRow(r, schema)))
    state = pagination.nextState(state, response, json, records.size)
    options.paginationHasMorePath.foreach { path =>
      if (JsonPath.selectBoolean(json, path).contains(false)) state = state.copy(done = true)
    }
    fetchedFirstPage = true
  }

  override def next(): Boolean = {
    if (finished) return false
    while (buffer.isEmpty && (!state.done || !fetchedFirstPage)) {
      fetchNextPage()
    }
    if (buffer.nonEmpty) {
      current = buffer.dequeue()
      true
    } else {
      finished = true
      false
    }
  }

  override def get(): InternalRow = current

  override def close(): Unit = ()
}
