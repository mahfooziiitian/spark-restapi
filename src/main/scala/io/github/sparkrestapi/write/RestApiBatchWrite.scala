package io.github.sparkrestapi.write

import io.github.sparkrestapi.options.RestApiOptions
import org.apache.spark.sql.connector.write.{BatchWrite, DataWriterFactory, PhysicalWriteInfo, WriterCommitMessage}
import org.apache.spark.sql.types.StructType

case class RestApiWriterCommitMessage(partitionId: Int, taskId: Long, recordsWritten: Long) extends WriterCommitMessage

class RestApiBatchWrite(schema: StructType, options: RestApiOptions) extends BatchWrite {
  override def createBatchWriterFactory(info: PhysicalWriteInfo): DataWriterFactory =
    new RestApiDataWriterFactory(schema, options)

  override def commit(messages: Array[WriterCommitMessage]): Unit = {
    val total = messages.collect { case m: RestApiWriterCommitMessage => m.recordsWritten }.sum
    // No-op beyond bookkeeping: each task already durably POSTed/PUT its records to the REST API.
    logCommit(total)
  }

  override def abort(messages: Array[WriterCommitMessage]): Unit = {
    // Best effort only: REST APIs generally have no transactional rollback. Downstream systems
    // should design idempotent endpoints (e.g. upsert-by-id) so retried batches are safe.
  }

  private def logCommit(total: Long): Unit =
    org.slf4j.LoggerFactory.getLogger(getClass).info(s"RestApiBatchWrite committed $total records to ${options.url}")
}
