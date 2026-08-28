package io.github.sparkrestapi.read

import io.github.sparkrestapi.options.RestApiOptions
import org.apache.spark.sql.connector.read.{Batch, InputPartition, PartitionReaderFactory, Scan}
import org.apache.spark.sql.types.StructType

/** A `Scan` over a REST API endpoint. Also implements `Batch` directly since batch reads never
  * need a distinct planning phase beyond partitioning. */
class RestApiScan(schema: StructType, options: RestApiOptions, sinceValue: Option[String])
    extends Scan
    with Batch {

  override def readSchema(): StructType = schema

  override def toBatch: Batch = this

  /** One InputPartition per configured partition value, enabling multiple executors/tasks to
    * fetch (and paginate through) different slices of the API concurrently. If no partition
    * values are configured, a single partition performs the full paginated fetch. */
  override def planInputPartitions(): Array[InputPartition] = {
    val values = options.partitionValues
    if (values.isEmpty) Array(RestApiInputPartition(None, sinceValue))
    else values.map(v => RestApiInputPartition(Some(v), sinceValue)).toArray
  }

  override def createReaderFactory(): PartitionReaderFactory =
    new RestApiPartitionReaderFactory(schema, options)
}
