package io.github.sparkrestapi.write

import io.github.sparkrestapi.auth.AuthProvider
import io.github.sparkrestapi.client.RestApiClient
import io.github.sparkrestapi.options.RestApiOptions
import io.github.sparkrestapi.schema.JsonRowConverter
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.write.{DataWriter, WriterCommitMessage}
import org.apache.spark.sql.types.StructType

import scala.collection.mutable.ArrayBuffer

/** Writes rows to a REST API endpoint. Rows are buffered up to `write.batchSize` and flushed as a
  * single request whose body is a JSON array (wrapped at `write.bodyPath` if configured), or, when
  * `write.batchSize == 1` (the default), sent one row per request so per-row URL templating (e.g.
  * `POST /users/{id}`) can be used for upsert-style APIs. */
class RestApiDataWriter(schema: StructType, options: RestApiOptions, partitionId: Int, taskId: Long) extends DataWriter[InternalRow] {

  private val auth = AuthProvider.fromOptions(options)
  private val client = new RestApiClient(options, auth)
  private val buffer = new ArrayBuffer[InternalRow]()
  private var written = 0L

  override def write(record: InternalRow): Unit = {
    buffer += record.copy()
    if (buffer.size >= options.writeBatchSize) flush()
  }

  private def flush(): Unit = {
    if (buffer.isEmpty) return
    if (options.writeBatchSize <= 1) {
      buffer.foreach(sendSingle)
    } else {
      sendBatch(buffer.toSeq)
    }
    written += buffer.size
    buffer.clear()
  }

  private def sendSingle(row: InternalRow): Unit = {
    val node = JsonRowConverter.toJsonNode(row, schema)
    val url = templateUrl(options.url, row)
    client.execute(url, options.method, Map.empty, body = Some(node.toString))
  }

  private def sendBatch(rows: Seq[InternalRow]): Unit = {
    val mapper = io.github.sparkrestapi.json.JsonPath.mapper
    val arrayNode = mapper.createArrayNode()
    rows.foreach(r => arrayNode.add(JsonRowConverter.toJsonNode(r, schema)))
    val bodyNode =
      if (options.writeBodyPath == "$") arrayNode
      else {
        val wrapper = mapper.createObjectNode()
        wrapper.set(options.writeBodyPath.stripPrefix("$.").stripPrefix("$"), arrayNode)
        wrapper
      }
    client.execute(options.url, options.method, Map.empty, body = Some(bodyNode.toString))
  }

  /** Substitutes `{fieldName}` placeholders in the URL with the corresponding row value, enabling
    * REST-ful per-record endpoints such as `PUT /orders/{orderId}`. */
  private def templateUrl(url: String, row: InternalRow): String = {
    schema.fields.zipWithIndex.foldLeft(url) { case (acc, (field, i)) =>
      val placeholder = s"{${field.name}}"
      if (acc.contains(placeholder) && !row.isNullAt(i)) {
        val value = row.get(i, field.dataType) match {
          case s: org.apache.spark.unsafe.types.UTF8String => s.toString
          case other => String.valueOf(other)
        }
        acc.replace(placeholder, value)
      } else acc
    }
  }

  override def commit(): WriterCommitMessage = {
    flush()
    RestApiWriterCommitMessage(partitionId, taskId, written)
  }

  override def abort(): Unit = ()

  override def close(): Unit = ()
}
