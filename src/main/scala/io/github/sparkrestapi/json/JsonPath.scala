package io.github.sparkrestapi.json

import com.fasterxml.jackson.databind.node.{ArrayNode, MissingNode}
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.module.scala.DefaultScalaModule

/** Minimal JSONPath-like navigation supporting the common subset needed by this connector:
  * `$`, `$.a.b`, `$.a[0].b`, `$.a.b[*]`. This intentionally avoids pulling in a full JSONPath
  * dependency to keep the library lightweight.
  */
object JsonPath {

  val mapper: ObjectMapper = new ObjectMapper().registerModule(DefaultScalaModule)

  def parse(text: String): JsonNode = mapper.readTree(text)

  /** Resolves a dotted/bracket path against a JsonNode. Returns MissingNode.getInstance() if not found. */
  def select(root: JsonNode, path: String): JsonNode = {
    if (path == null || path.isEmpty || path == "$") return root
    val tokens = tokenize(path)
    tokens.foldLeft(root) {
      case (node, _) if node == null || node.isMissingNode => MissingNode.getInstance()
      case (node, Field(name))   => Option(node.get(name)).getOrElse(MissingNode.getInstance())
      case (node, Index(i))      => if (node.isArray && i < node.size()) node.get(i) else MissingNode.getInstance()
      case (node, Wildcard)      => node // caller handles array iteration explicitly
    }
  }

  /** Returns the elements to treat as "records" for a response body given a data path.
    * If the resolved node is an array, its elements are returned; otherwise the single node itself. */
  def selectRecords(root: JsonNode, path: String): Seq[JsonNode] = {
    val node = select(root, path)
    if (node == null || node.isMissingNode) Seq.empty
    else if (node.isArray) {
      val arr = node.asInstanceOf[ArrayNode]
      (0 until arr.size()).map(arr.get)
    } else Seq(node)
  }

  def selectText(root: JsonNode, path: String): Option[String] = {
    val node = select(root, path)
    if (node == null || node.isMissingNode || node.isNull) None
    else Some(node.asText())
  }

  def selectBoolean(root: JsonNode, path: String): Option[Boolean] = {
    val node = select(root, path)
    if (node == null || node.isMissingNode || node.isNull) None
    else Some(node.asBoolean())
  }

  private sealed trait Token
  private case class Field(name: String) extends Token
  private case class Index(i: Int) extends Token
  private case object Wildcard extends Token

  private def tokenize(path: String): Seq[Token] = {
    val cleaned = if (path.startsWith("$")) path.stripPrefix("$") else path
    val parts = cleaned.split("\\.").filter(_.nonEmpty)
    parts.flatMap { part =>
      val bracketIdx = part.indexOf('[')
      if (bracketIdx < 0) Seq(Field(part))
      else {
        val fieldPart = part.substring(0, bracketIdx)
        val rest = part.substring(bracketIdx)
        val indices = "\\[(\\*|\\d+)\\]".r.findAllMatchIn(rest).map(_.group(1)).toSeq
        val fieldTok = if (fieldPart.nonEmpty) Seq(Field(fieldPart)) else Seq.empty
        fieldTok ++ indices.map {
          case "*" => Wildcard
          case n   => Index(n.toInt)
        }
      }
    }
  }
}
