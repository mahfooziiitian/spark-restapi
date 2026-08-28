package io.github.sparkrestapi.client

import io.github.sparkrestapi.auth.AuthProvider
import io.github.sparkrestapi.options.RestApiOptions

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

case class RestApiResponse(statusCode: Int, headers: Map[String, Seq[String]], body: String)

/** A very small token-bucket-ish rate limiter: ensures at most `requestsPerSecond` requests are
  * issued per second per JVM (i.e. per executor / partition reader). A value of 0 disables limiting. */
class RateLimiter(requestsPerSecond: Double) extends Serializable {
  private val intervalNanos: Long = if (requestsPerSecond <= 0) 0L else (1e9 / requestsPerSecond).toLong
  @transient private lazy val lastCallNanos: AtomicLong = new AtomicLong(0L)

  def acquire(): Unit = {
    if (intervalNanos <= 0) return
    val tracker = lastCallNanos
    var waited = false
    while (!waited) {
      val now = System.nanoTime()
      val last = tracker.get()
      val earliestNext = last + intervalNanos
      if (now >= earliestNext) {
        if (tracker.compareAndSet(last, now)) waited = true
      } else {
        val sleepNanos = earliestNext - now
        TimeUnit.NANOSECONDS.sleep(sleepNanos)
      }
    }
  }
}

/** Thin, retrying, rate-limited HTTP client used by both the read and write paths. Built on top of
  * the JDK's built-in `java.net.http.HttpClient` so no extra runtime HTTP dependency is required.
  */
class RestApiClient(opts: RestApiOptions, auth: AuthProvider) extends Serializable {

  @transient private lazy val httpClient: HttpClient = HttpClient.newBuilder()
    .connectTimeout(Duration.ofMillis(opts.timeoutConnectMs))
    .followRedirects(HttpClient.Redirect.NORMAL)
    .build()

  @transient private lazy val rateLimiter: RateLimiter = new RateLimiter(opts.rateLimitRequestsPerSecond)

  /** Executes a request with retry/backoff on configured status codes and transient network errors. */
  def execute(
      url: String,
      method: String,
      queryParams: Map[String, String],
      extraHeaders: Map[String, String] = Map.empty,
      body: Option[String] = None
  ): RestApiResponse = {
    val fullUrl = buildUrl(url, queryParams ++ auth.queryParams())
    var attempt = 0
    var backoff = opts.retryBackoffMs
    var lastError: Option[Throwable] = None

    while (attempt <= opts.retryMaxRetries) {
      rateLimiter.acquire()
      try {
        val builder = HttpRequest.newBuilder()
          .uri(URI.create(fullUrl))
          .timeout(Duration.ofMillis(opts.timeoutReadMs))

        (opts.headers ++ auth.headers() ++ extraHeaders).foreach { case (k, v) => builder.header(k, v) }

        val bodyPublisher = body match {
          case Some(b) => HttpRequest.BodyPublishers.ofString(b)
          case None    => HttpRequest.BodyPublishers.noBody()
        }
        method.toUpperCase match {
          case "GET"    => builder.GET()
          case "POST"   => builder.POST(bodyPublisher).header("Content-Type", "application/json")
          case "PUT"    => builder.PUT(bodyPublisher).header("Content-Type", "application/json")
          case "PATCH"  => builder.method("PATCH", bodyPublisher).header("Content-Type", "application/json")
          case "DELETE" => builder.DELETE()
          case other    => throw new IllegalArgumentException(s"Unsupported HTTP method: $other")
        }

        val response = httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString())
        val headers = response.headers().map().asScala.map { case (k, v) => k -> v.asScala.toSeq }.toMap
        val restResponse = RestApiResponse(response.statusCode(), headers, response.body())

        if (opts.retryStatusCodes.contains(restResponse.statusCode) && attempt < opts.retryMaxRetries) {
          val retryAfterMs = headers.get("Retry-After").flatMap(_.headOption).flatMap(v => scala.util.Try(v.toLong * 1000).toOption)
          Thread.sleep(retryAfterMs.getOrElse(backoff))
          backoff = Math.min((backoff * opts.retryBackoffMultiplier).toLong, opts.retryMaxBackoffMs)
          attempt += 1
        } else if (restResponse.statusCode >= 400) {
          if (opts.retryStatusCodes.contains(restResponse.statusCode)) {
            throw new RuntimeException(s"REST API request to $fullUrl failed after $attempt retries with status ${restResponse.statusCode}: ${restResponse.body}")
          }
          throw new RuntimeException(s"REST API request to $fullUrl failed with status ${restResponse.statusCode}: ${restResponse.body}")
        } else {
          return restResponse
        }
      } catch {
        case NonFatal(e) if attempt < opts.retryMaxRetries =>
          lastError = Some(e)
          Thread.sleep(backoff)
          backoff = Math.min((backoff * opts.retryBackoffMultiplier).toLong, opts.retryMaxBackoffMs)
          attempt += 1
      }
    }
    throw new RuntimeException(s"REST API request to $fullUrl failed after ${opts.retryMaxRetries} retries", lastError.orNull)
  }

  private def buildUrl(base: String, params: Map[String, String]): String = {
    if (params.isEmpty) base
    else {
      val query = params.map { case (k, v) => s"${urlEncode(k)}=${urlEncode(v)}" }.mkString("&")
      if (base.contains("?")) s"$base&$query" else s"$base?$query"
    }
  }

  private def urlEncode(s: String): String = java.net.URLEncoder.encode(s, "UTF-8")
}
