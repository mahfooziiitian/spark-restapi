# spark-restapi examples

Small, runnable sample apps demonstrating the `rest-api` Spark Data Source. Each example is a
standalone `main` — no cluster or `spark-submit` required, just `sbt`.

| Example | Demonstrates | Network |
|---|---|---|
| `ReadBasicExample` | Explicit schema, static query params | live: jsonplaceholder.typicode.com |
| `ReadPaginationExample` | Schema inference, `page`/`pageSize` pagination | live: jsonplaceholder.typicode.com |
| `ReadAuthExample` | Bearer token authentication | live: httpbin.org |
| `WriteExample` | Per-row POST with URL templating | live: jsonplaceholder.typicode.com |
| `IncrementalIngestionExample` | Filter pushdown → `since` request param, `IncrementalStateStore` | offline (embedded server) |
| `RetryAndRateLimitExample` | Retry-with-backoff on transient failures, request-rate capping | offline (embedded server) |

## Running

From the repository root:

```bash
sbt "examples/runMain io.github.sparkrestapi.examples.ReadBasicExample"
sbt "examples/runMain io.github.sparkrestapi.examples.ReadPaginationExample"
sbt "examples/runMain io.github.sparkrestapi.examples.ReadAuthExample"
sbt "examples/runMain io.github.sparkrestapi.examples.WriteExample"
sbt "examples/runMain io.github.sparkrestapi.examples.IncrementalIngestionExample"
sbt "examples/runMain io.github.sparkrestapi.examples.RetryAndRateLimitExample"
```

The `examples` module depends on the root `spark-restapi` project directly (no published
artifact needed) and pulls in Spark as a normal (non-`Provided`) dependency so it runs standalone
via `sbt run`. The three examples that hit `jsonplaceholder.typicode.com` / `httpbin.org` require
outbound internet access; the incremental-ingestion and retry/rate-limit examples spin up a tiny
embedded `com.sun.net.httpserver.HttpServer` and work fully offline.
