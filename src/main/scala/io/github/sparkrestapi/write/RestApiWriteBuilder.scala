package io.github.sparkrestapi.write

import io.github.sparkrestapi.options.RestApiOptions
import org.apache.spark.sql.connector.write.{BatchWrite, WriteBuilder}
import org.apache.spark.sql.types.StructType

class RestApiWriteBuilder(schema: StructType, options: RestApiOptions) extends WriteBuilder {
  override def buildForBatch(): BatchWrite = new RestApiBatchWrite(schema, options)
}
