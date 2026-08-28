package io.github.sparkrestapi.read

import org.apache.spark.sql.connector.read.InputPartition

/** One unit of parallel work: an optional partition value (substituted into the URL / sent as a
  * query param, see `partitions.values` / `partitions.param`) plus the effective incremental
  * "since" value resolved once on the driver (from a pushed-down filter, `incremental.start`, or
  * the incremental state store) and shipped to executors. */
case class RestApiInputPartition(partitionValue: Option[String], sinceValue: Option[String]) extends InputPartition
