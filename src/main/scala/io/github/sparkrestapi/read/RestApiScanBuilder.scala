package io.github.sparkrestapi.read

import io.github.sparkrestapi.options.RestApiOptions
import org.apache.spark.sql.connector.read.{Scan, ScanBuilder, SupportsPushDownFilters}
import org.apache.spark.sql.sources.{EqualTo, Filter, GreaterThan, GreaterThanOrEqual}
import org.apache.spark.sql.types.StructType

/** Builds the `Scan` for a read. Supports pushing down a simple predicate on the configured
  * `incremental.column` (e.g. `updated_at > '2024-01-01'`) down into the `since` request
  * parameter, which lets ordinary Spark SQL / DataFrame filters drive incremental extraction
  * without any extra API surface, e.g.:
  *
  * {{{
  *   spark.read.format("rest-api")
  *     .option("url", "https://api.example.com/orders")
  *     .option("incremental.column", "updated_at")
  *     .option("incremental.param", "since")
  *     .load()
  *     .filter($"updated_at" > "2024-01-01T00:00:00Z")
  * }}}
  */
class RestApiScanBuilder(schema: StructType, options: RestApiOptions)
    extends ScanBuilder
    with SupportsPushDownFilters {

  private var pushedFilterArray: Array[Filter] = Array.empty
  private var sinceValueOpt: Option[String] = None

  override def pushFilters(filters: Array[Filter]): Array[Filter] = {
    val incrementalColumn = options.incrementalColumn
    val (pushed, remaining) = filters.partition {
      case GreaterThan(attr, value) if incrementalColumn.contains(attr) =>
        sinceValueOpt = Some(String.valueOf(value)); true
      case GreaterThanOrEqual(attr, value) if incrementalColumn.contains(attr) =>
        sinceValueOpt = Some(String.valueOf(value)); true
      case EqualTo(attr, value) if incrementalColumn.contains(attr) =>
        sinceValueOpt = Some(String.valueOf(value)); true
      case _ => false
    }
    pushedFilterArray = pushed
    remaining
  }

  override def pushedFilters(): Array[Filter] = pushedFilterArray

  override def build(): Scan = {
    val effectiveSince = sinceValueOpt.orElse(options.incrementalStart)
    new RestApiScan(schema, options, effectiveSince)
  }
}
