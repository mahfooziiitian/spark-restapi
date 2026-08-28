package io.github.sparkrestapi.auth

import io.github.sparkrestapi.options.RestApiOptions

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.util.Base64
import java.util.concurrent.atomic.AtomicReference

/** Strategy for authenticating outgoing REST requests. Implementations must be Serializable so
  * they can be shipped to executors as part of the (serializable) partition reader/writer state.
  */
trait AuthProvider extends Serializable {
  /** Mutates/returns request headers to add for authentication. */
  def headers(): Map[String, String]

  /** Extra query params required for authentication (e.g. API key as query param). */
  def queryParams(): Map[String, String] = Map.empty
}

object AuthProvider {
  def fromOptions(opts: RestApiOptions): AuthProvider = opts.authType match {
    case "none"   => NoAuth
    case "basic"  => BasicAuth(opts.authUsername.getOrElse(""), opts.authPassword.getOrElse(""))
    case "bearer" => BearerTokenAuth(opts.authToken.getOrElse(
      throw new IllegalArgumentException("auth.token is required for auth.type=bearer")))
    case "apikey" =>
      ApiKeyAuth(opts.authApiKeyHeader, opts.authApiKeyValue.getOrElse(
        throw new IllegalArgumentException("auth.apiKeyValue is required for auth.type=apikey")),
        opts.authApiKeyParam)
    case "oauth2" =>
      OAuth2ClientCredentialsAuth(
        tokenUrl = opts.authTokenUrl.getOrElse(throw new IllegalArgumentException("auth.tokenUrl is required for auth.type=oauth2")),
        clientId = opts.authClientId.getOrElse(""),
        clientSecret = opts.authClientSecret.getOrElse(""),
        scope = opts.authScope
      )
    case other => throw new IllegalArgumentException(s"Unsupported auth.type: $other")
  }
}

object NoAuth extends AuthProvider {
  override def headers(): Map[String, String] = Map.empty
}

case class BasicAuth(username: String, password: String) extends AuthProvider {
  override def headers(): Map[String, String] = {
    val encoded = Base64.getEncoder.encodeToString(s"$username:$password".getBytes(StandardCharsets.UTF_8))
    Map("Authorization" -> s"Basic $encoded")
  }
}

case class BearerTokenAuth(token: String) extends AuthProvider {
  override def headers(): Map[String, String] = Map("Authorization" -> s"Bearer $token")
}

case class ApiKeyAuth(headerName: String, value: String, paramName: Option[String] = None) extends AuthProvider {
  override def headers(): Map[String, String] = if (paramName.isEmpty) Map(headerName -> value) else Map.empty
  override def queryParams(): Map[String, String] = paramName.map(p => Map(p -> value)).getOrElse(Map.empty)
}

/** OAuth2 client-credentials grant. Fetches and caches an access token, refreshing it once it
  * (heuristically) expires. Token retrieval itself goes through java.net.http directly (rather
  * than RestApiClient) to avoid a circular dependency between auth and the HTTP client.
  */
case class OAuth2ClientCredentialsAuth(
    tokenUrl: String,
    clientId: String,
    clientSecret: String,
    scope: Option[String] = None
) extends AuthProvider {

  @transient private lazy val httpClient: HttpClient = HttpClient.newHttpClient()
  @transient private lazy val cached: AtomicReference[(String, Long)] = new AtomicReference(("", 0L))

  override def headers(): Map[String, String] = Map("Authorization" -> s"Bearer ${token()}")

  private def token(): String = {
    val (tok, expiry) = cached.get()
    if (tok.nonEmpty && System.currentTimeMillis() < expiry) tok
    else synchronized {
      val (tok2, expiry2) = cached.get()
      if (tok2.nonEmpty && System.currentTimeMillis() < expiry2) tok2
      else {
        val (newTok, ttlSeconds) = fetchToken()
        cached.set((newTok, System.currentTimeMillis() + Math.max(0, ttlSeconds - 30) * 1000L))
        newTok
      }
    }
  }

  private def fetchToken(): (String, Long) = {
    val form = new StringBuilder("grant_type=client_credentials")
      .append("&client_id=").append(java.net.URLEncoder.encode(clientId, "UTF-8"))
      .append("&client_secret=").append(java.net.URLEncoder.encode(clientSecret, "UTF-8"))
    scope.foreach(s => form.append("&scope=").append(java.net.URLEncoder.encode(s, "UTF-8")))

    val request = HttpRequest.newBuilder()
      .uri(URI.create(tokenUrl))
      .header("Content-Type", "application/x-www-form-urlencoded")
      .POST(HttpRequest.BodyPublishers.ofString(form.toString))
      .build()

    val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
    if (response.statusCode() >= 300) {
      throw new RuntimeException(s"OAuth2 token request failed with status ${response.statusCode()}: ${response.body()}")
    }
    val node = io.github.sparkrestapi.json.JsonPath.parse(response.body())
    val accessToken = Option(node.get("access_token")).map(_.asText()).getOrElse(
      throw new RuntimeException(s"OAuth2 token response missing access_token: ${response.body()}"))
    val expiresIn = Option(node.get("expires_in")).map(_.asLong()).getOrElse(3600L)
    (accessToken, expiresIn)
  }
}
