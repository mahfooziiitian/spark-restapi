package io.github.sparkrestapi.read

import io.github.sparkrestapi.options.RestApiOptions
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.read.{InputPartition, PartitionReader, PartitionReaderFactory}
import org.apache.spark.sql.types.StructType

class RestApiPartitionReaderFactory(schema: StructType, options: RestApiOptions) extends PartitionReaderFactory {
  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = partition match {
    case p: RestApiInputPartition => new RestApiPartitionReader(schema, options, p)
    case other => throw new IllegalArgumentException(s"Unexpected partition type: $other")
  }
}
