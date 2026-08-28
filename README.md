# spark-restapi

A Spark Data Source (DSv2) connector, written in Scala for **Apache Spark 4**, that lets you
`spark.read.format("rest-api")` / `df.write.format("rest-api")` against arbitrary JSON REST APIs
with the same distributed-execution semantics as any other Spark source.

## Features

- **Spark-native DSv2 integration** — `TableProvider` / `SupportsRead` / `SupportsWrite`, auto
  registered via `META-INF/services` under the short name `rest-api`.
- **Distributed execution** — reads are split into `InputPartition`s (one per configured
  partition value) so multiple executors fetch/paginate independently and in parallel; writes are
  distributed across output partitions the same way any Spark write is.
- **Pagination** — pluggable strategies: `none`, `offset`/`limit`, `page`/`pageSize`, cursor-based
  (cursor read out of the JSON response body), and RFC-5988 `Link` header (GitHub-style).
- **Authentication** — `none`, HTTP `basic`, `bearer` token, API key (header or query param), and
  OAuth2 client-credentials (with automatic token caching/refresh).
- **Schema management** — supply an explicit `.schema(...)`, or let the connector infer a
  `StructType` by sampling and merging/widening types across the first N JSON records.
- **Retries & rate limiting** — exponential backoff with jitter-free capped growth, configurable
  retryable status codes, `Retry-After` header support, and a per-JVM token-bucket rate limiter.
- **Incremental ingestion** — a configured `incremental.column` participates in normal Spark
  filter pushdown (`SupportsPushDownFilters`): `df.filter($"updated_at" > lastValue)` is
  automatically translated into a `since=...` request parameter. An optional file-based
  high-water-mark store (`incremental.stateStore`) lets batch jobs persist/resume progress across
  runs on any Hadoop-compatible filesystem (local, HDFS, S3, DBFS, ...).

## Quick start

```scala
import org.apache.spark.sql.SparkSession

val spark = SparkSession.builder().appName("rest-api-demo").getOrCreate()

// Read
val df = spark.read.format("rest-api")
  .option("url", "https://api.example.com/v1/orders")
  .option("auth.type", "bearer")
  .option("auth.token", sys.env("API_TOKEN"))
  .option("pagination.type", "offset")
  .option("pagination.limit", "200")
  .option("dataPath", "$.data.items")
  .load()

df.filter($"status" === "shipped").show()

// Write (upsert-style per-record PUT)
df.write.format("rest-api")
  .option("url", "https://api.example.com/v1/orders/{id}")
  .option("method", "PUT")
  .mode("append")
  .save()
```

## Configuration reference

All configuration is passed via `.option(key, value)` (read) / `.option(key, value)` (write).

### Endpoint

| Option | Default | Description |
|---|---|---|
| `url` | *(required)* | Base endpoint URL. For writes, may contain `{fieldName}` placeholders substituted from each row for per-record REST endpoints. |
| `method` | `GET` | HTTP method (`GET`/`POST`/`PUT`/`PATCH`/`DELETE`). |
| `dataPath` | `$` | JSONPath-lite locating the array (or single object) of records in the response body, e.g. `$.data.items`. |
| `headers.<name>` | | Static header to send with every request. |
| `query.<name>` | | Static query parameter to send with every request. |
| `timeout.connectMs` / `timeout.readMs` | `10000` / `30000` | Connection/read timeouts. |

### Auth (`auth.type` = `none` \| `basic` \| `bearer` \| `apikey` \| `oauth2`)

| Option | Applies to | Description |
|---|---|---|
| `auth.username` / `auth.password` | basic | HTTP Basic credentials. |
| `auth.token` | bearer | Static bearer token. |
| `auth.apiKeyHeader` / `auth.apiKeyValue` / `auth.apiKeyParam` | apikey | API key sent as a header (default) or, if `auth.apiKeyParam` is set, as a query parameter. |
| `auth.tokenUrl` / `auth.clientId` / `auth.clientSecret` / `auth.scope` | oauth2 | Client-credentials grant; tokens are cached and refreshed automatically. |

### Pagination (`pagination.type` = `none` \| `offset` \| `page` \| `cursor` \| `link-header`)

| Option | Applies to | Description |
|---|---|---|
| `pagination.param.offset` / `pagination.param.limit` / `pagination.limit` | offset | Query param names and page size. |
| `pagination.param.page` / `pagination.startPage` | page | Query param name and first page number. |
| `pagination.param.cursor` / `pagination.cursor.jsonPath` | cursor | Query param name to send, and JSONPath to read the next cursor from the response body. |
| `pagination.linkRel` | link-header | `rel` value to follow (default `next`). |
| `pagination.hasMore.jsonPath` | any | Optional JSONPath to a boolean field that force-stops pagination when `false`. |
| `pagination.maxPages` | any | Safety cap on the number of pages fetched per partition. |

### Retry & rate limiting

| Option | Default | Description |
|---|---|---|
| `retry.maxRetries` | `3` | Max retry attempts per request. |
| `retry.backoffMs` / `retry.backoffMultiplier` / `retry.maxBackoffMs` | `500` / `2.0` / `30000` | Exponential backoff parameters; `Retry-After` response header overrides the computed delay when present. |
| `retry.statusCodes` | `429,500,502,503,504` | Status codes that trigger a retry. |
| `rateLimit.requestsPerSecond` | `0` (disabled) | Caps outbound request rate per task/executor. |

### Partitioning (distributed execution)

| Option | Description |
|---|---|
| `partitions.values` | Comma-separated values, one per Spark partition (e.g. tenant IDs, date buckets). Each value substitutes `{partition}` in `url`, or is sent via `partitions.param` if set. |
| `partitions.param` | Query param name to carry the partition value (alternative to URL templating). |

### Incremental ingestion

| Option | Description |
|---|---|
| `incremental.column` | Column name eligible for filter pushdown into the `since` request param. |
| `incremental.param` | Request query param name used to carry the since value (default `since`). |
| `incremental.start` | Fallback since value when no filter is pushed down. |
| `incremental.stateStore` | Path (any Hadoop FS) to persist/read the high-water-mark across job runs via `IncrementalStateStore`. |

### Write

| Option | Default | Description |
|---|---|---|
| `write.batchSize` | `1` | Rows per HTTP request. `1` sends one request per row (enables `{field}` URL templating); `>1` batches rows into a single JSON array body. |
| `write.bodyPath` | `$` | Wraps the batched array under this JSON path (e.g. `$.data` → `{"data": [...]}`). |

## Design notes

- Built on the JDK's built-in `java.net.http.HttpClient` — no extra runtime HTTP dependency.
- JSON parsing uses Jackson (already a Spark dependency); a lightweight `JsonPath` helper supports
  the common `$.a.b[0].c` subset without pulling in a full JSONPath library.
- Schema inference (`SchemaInference`) samples records and widens/merges types across the sample,
  independent of Spark's private JSON inference internals.
- Writes are best-effort/idempotency-dependent: REST APIs generally have no distributed
  transaction protocol, so `BatchWrite.abort` is a no-op — design target endpoints to be
  idempotent (e.g. upsert-by-id) so retried Spark tasks are safe.

## Examples

See [`examples/`](examples/) for runnable sample apps (no cluster required — plain `sbt run`)
covering reads with explicit/inferred schema, pagination, auth, writes, incremental ingestion
(filter pushdown → `since` param), and retry/rate-limit behavior:

```bash
sbt "examples/runMain io.github.sparkrestapi.examples.ReadBasicExample"
```

## Building & testing

```bash
sbt compile
sbt test
```

Tests spin up an embedded JDK `HttpServer` and a local `SparkSession` to exercise pagination,
auth, retries, filter-pushdown-based incremental reads, and batched/templated writes end to end
without any external services or mocking frameworks.
