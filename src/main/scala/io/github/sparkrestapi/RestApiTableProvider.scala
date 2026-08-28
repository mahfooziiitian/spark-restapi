package io.github.sparkrestapi

import io.github.sparkrestapi.client.RestApiClient
import io.github.sparkrestapi.auth.AuthProvider
import io.github.sparkrestapi.json.JsonPath
import io.github.sparkrestapi.options.RestApiOptions
import io.github.sparkrestapi.schema.SchemaInference
import org.apache.spark.sql.connector.catalog.{Table, TableProvider}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.sources.DataSourceRegister
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import java.util
import scala.jdk.CollectionConverters._

/** Entry point registered via `spark.read.format("rest-api")` / `META-INF/services`. Reads flow
  * through `RestApiScanBuilder` -> `RestApiScan` -> `RestApiPartitionReader`; writes flow through
  * `RestApiWriteBuilder` -> `RestApiBatchWrite` -> `RestApiDataWriter`. See the package README for
  * the full list of supported `.option(...)` keys (auth, pagination, retry, rate limiting,
  * partitioning and incremental ingestion). */
class RestApiTableProvider extends TableProvider with DataSourceRegister {

  override def shortName(): String = "rest-api"

  override def supportsExternalMetadata(): Boolean = true

  override def inferSchema(options: CaseInsensitiveStringMap): StructType = {
    val opts = RestApiOptions(options)
    val auth = AuthProvider.fromOptions(opts)
    val client = new RestApiClient(opts, auth)
    val sampleParams = opts.queryParams ++ opts.incrementalStart.map(v => opts.incrementalParam -> v).toMap
    val response = client.execute(opts.url, "GET", sampleParams)
    val json = JsonPath.parse(response.body)
    val records = JsonPath.selectRecords(json, opts.dataPath).take(50)
    val schema = SchemaInference.inferFromRecords(records)
    if (schema.fields.isEmpty)
      throw new IllegalStateException(
        s"Could not infer a schema from ${opts.url} (dataPath=${opts.dataPath}). " +
          "Provide an explicit schema via .schema(...) or adjust the 'dataPath' option.")
    schema
  }

  override def inferPartitioning(options: CaseInsensitiveStringMap): Array[Transform] = Array.empty

  override def getTable(schema: StructType, partitioning: Array[Transform], properties: util.Map[String, String]): Table = {
    val opts = RestApiOptions.fromRawMap(properties.asScala.toMap)
    new RestApiTable(schema, opts)
  }
}
