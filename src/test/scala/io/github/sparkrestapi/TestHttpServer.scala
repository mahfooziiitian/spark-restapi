package io.github.sparkrestapi

import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import scala.collection.mutable

/** Minimal embedded HTTP server (JDK built-in `com.sun.net.httpserver`) used to exercise the
  * connector end-to-end without any external network dependency or mocking framework. */
class TestHttpServer {
  private val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
  server.setExecutor(null)

  val receivedRequests: mutable.ArrayBuffer[TestHttpServer.RecordedRequest] = mutable.ArrayBuffer.empty

  def port: Int = server.getAddress.getPort
  def baseUrl: String = s"http://127.0.0.1:$port"

  def handle(path: String)(f: HttpExchange => (Int, String)): Unit = {
    server.createContext(path, new HttpHandler {
      override def handle(exchange: HttpExchange): Unit = synchronized {
        val body = new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8)
        val headers = {
          import scala.jdk.CollectionConverters._
          exchange.getRequestHeaders.asScala.map { case (k, v) => k -> v.asScala.toSeq }.toMap
        }
        receivedRequests += TestHttpServer.RecordedRequest(
          exchange.getRequestMethod, exchange.getRequestURI.toString, headers, body)
        val (status, respBody) = f(exchange)
        val bytes = respBody.getBytes(StandardCharsets.UTF_8)
        exchange.getResponseHeaders.add("Content-Type", "application/json")
        exchange.sendResponseHeaders(status, bytes.length)
        val os = exchange.getResponseBody
        try os.write(bytes) finally os.close()
      }
    })
  }

  def start(): Unit = server.start()
  def stop(): Unit = server.stop(0)
}

object TestHttpServer {
  case class RecordedRequest(method: String, uri: String, headers: Map[String, Seq[String]], body: String)
}
