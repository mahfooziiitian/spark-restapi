# Copilot instructions for spark-restapi

`spark-restapi` is a Scala library implementing a Spark **Data Source V2 (DSv2)** connector that
lets Spark read from and write to arbitrary JSON REST APIs (`spark.read.format("rest-api")` /
`df.write.format("rest-api")`), targeting **Apache Spark 4** and **Scala 2.13**.

## Project layout

- `build.sbt` — multi-module sbt build:
  - root project (`spark-restapi`) — the library itself. Spark is a `Provided` dependency (the
    library ships without bundling Spark; it's supplied by the host application/cluster).
  - `examples` subproject — runnable demo apps (`sbt "examples/runMain ..."`). Spark is a
    **normal** (non-`Provided`) dependency here so examples run standalone via `sbt run`.
- `src/main/scala/io/github/sparkrestapi/` — library source, organized by concern:
  - `options/RestApiOptions.scala` — typed view over all `.option(...)` keys. **This is the
    single source of truth for configuration** — any new feature/option must be added here first.
  - `auth/` — pluggable `AuthProvider` implementations (none/basic/bearer/apikey/oauth2).
  - `pagination/` — pluggable `PaginationStrategy` implementations (none/offset/page/cursor/link-header).
  - `client/RestApiClient.scala` — HTTP execution: retry/backoff, rate limiting, auth/header wiring.
  - `json/JsonPath.scala` — lightweight JSONPath-lite subset (`$.a.b[0]`) used throughout; not a
    full JSONPath implementation — extend it deliberately, don't add a JSONPath dependency.
  - `schema/` — `SchemaInference` (sample-based type inference/widening) and `JsonRowConverter`
    (JSON <-> `InternalRow` conversion), independent of Spark's private JSON internals.
  - `read/` — DSv2 read path: `RestApiScanBuilder` (+ filter pushdown) -> `RestApiScan`/`Batch` ->
    `RestApiInputPartition` -> `RestApiPartitionReaderFactory` -> `RestApiPartitionReader`.
  - `write/` — DSv2 write path: `RestApiWriteBuilder` -> `RestApiBatchWrite` ->
    `RestApiDataWriterFactory` -> `RestApiDataWriter`.
  - `incremental/IncrementalStateStore.scala` — Hadoop-FS-backed high-water-mark persistence for
    resumable incremental batch jobs.
  - `RestApiTableProvider.scala` / `RestApiTable.scala` — the DSv2 entry point (`TableProvider`,
    `DataSourceRegister` short name `"rest-api"`), registered via
    `src/main/resources/META-INF/services/org.apache.spark.sql.sources.DataSourceRegister`.
- `src/test/scala/io/github/sparkrestapi/` — tests (ScalaTest `AnyFunSuite`):
  - Unit suites: `json/JsonPathSuite`, `pagination/PaginationStrategySuite`, `schema/SchemaInferenceSuite`.
  - `RestApiConnectorIntegrationSuite` — end-to-end against an embedded JDK
    `com.sun.net.httpserver.HttpServer` (`TestHttpServer.scala`) + local `SparkSession`. No mocking
    framework, no external network — prefer this style for new connector-level tests.
  - `LiveRestApiIntegrationSuite` — end-to-end against real public APIs (jsonplaceholder.typicode.com,
    httpbin.org). Uses `assume(apiAvailable, ...)` to skip gracefully when network is unavailable —
    follow this pattern for any new test that depends on live internet access.
- `examples/src/main/scala/io/github/sparkrestapi/examples/` — standalone runnable `main` apps
  demonstrating each major feature; keep these in sync with README option docs when adding features.
- `README.md` — the authoritative configuration reference (all `.option(...)` keys). **Update it
  whenever you add, rename, or change the default of an option.**

## Build, test, run

No network-optional local toolchain beyond the JDK and sbt is required.

```bash
sbt compile              # compile the library
sbt test                 # run all unit + integration tests (fork'd JVM, ~30s)
sbt "testOnly *ClassName" # run a single suite
sbt package               # build the library jar
sbt "examples/runMain io.github.sparkrestapi.examples.ReadBasicExample"  # run an example
```

`sbt` itself may need to be installed via SDKMAN (`sdk install sbt`) if not already on `PATH`; the
launcher reads `project/build.properties` and fetches the pinned sbt/Scala versions automatically
on first run (requires outbound network access to Maven Central).

## Conventions & gotchas

- **Option keys are matched case-insensitively** for fixed names (`url`, `auth.type`, etc.), but
  the dynamic-suffix options `headers.<Name>` and `query.<Name>` preserve the *original casing* of
  `<Name>` (HTTP header/query param names are frequently case-sensitive server-side). Do not
  reintroduce blanket `.toLowerCase` normalization of the options map — this was a real bug found
  via `LiveRestApiIntegrationSuite` (see git history) and regressed silently once before.
- Everything shipped to executors (`AuthProvider`, `PaginationStrategy`, `RestApiOptions`,
  `InputPartition` implementations, etc.) must remain `Serializable` — avoid non-serializable
  fields; use `@transient lazy val` for things like `HttpClient` instances that shouldn't be
  serialized.
- `RestApiClient` is the only place HTTP calls should be made — auth token refresh in
  `OAuth2ClientCredentialsAuth` is a deliberate, documented exception (avoids a circular dependency
  between `auth` and `client`).
- Prefer extending `JsonPath`'s existing token grammar over adding a JSONPath library dependency.
- Writes are best-effort: `BatchWrite.abort` is intentionally a no-op (REST APIs generally have no
  distributed transaction/rollback protocol) — don't add complex compensating-write logic without
  discussing the idempotency assumptions with the user first.
- When adding a new pagination strategy, auth type, or option, update in this order: `RestApiOptions`
  → the strategy/provider implementation → its `fromOptions` factory → `README.md` config table →
  (if user-facing enough) a new example under `examples/`.
- Tests are the primary safety net for this connector (no cluster available in review/CI). Any
  change to `read/`, `write/`, `client/`, `pagination/`, or `auth/` should include or update a test
  in `RestApiConnectorIntegrationSuite` (or a new embedded-server suite in the same style).
