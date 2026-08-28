package io.github.sparkrestapi

import io.github.sparkrestapi.options.RestApiOptions
import io.github.sparkrestapi.read.RestApiScanBuilder
import io.github.sparkrestapi.write.RestApiWriteBuilder
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.sql.connector.catalog.{SupportsRead, SupportsWrite, Table, TableCapability}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, WriteBuilder}
import org.apache.spark.sql.types.StructType

import java.util
import scala.jdk.CollectionConverters._

class RestApiTable(schema: StructType, options: RestApiOptions)
    extends Table
    with SupportsRead
    with SupportsWrite {

  override def name(): String = s"rest-api:${options.url}"

  override def schema(): StructType = schema

  override def capabilities(): util.Set[TableCapability] =
    Set(TableCapability.BATCH_READ, TableCapability.BATCH_WRITE, TableCapability.TRUNCATE).asJava

  override def newScanBuilder(caseInsensitiveStringMap: CaseInsensitiveStringMap): ScanBuilder =
    new RestApiScanBuilder(schema, options)

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder =
    new RestApiWriteBuilder(info.schema(), options)
}
