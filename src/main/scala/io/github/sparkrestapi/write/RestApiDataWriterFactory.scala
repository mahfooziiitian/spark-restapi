package io.github.sparkrestapi.write

import io.github.sparkrestapi.options.RestApiOptions
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.write.{DataWriter, DataWriterFactory}
import org.apache.spark.sql.types.StructType

class RestApiDataWriterFactory(schema: StructType, options: RestApiOptions) extends DataWriterFactory {
  override def createWriter(partitionId: Int, taskId: Long): DataWriter[InternalRow] =
    new RestApiDataWriter(schema, options, partitionId, taskId)
}
