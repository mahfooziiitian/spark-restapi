package io.github.sparkrestapi.schema

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import org.apache.spark.sql.types._

import scala.jdk.CollectionConverters._

/** Infers a Spark `StructType` from a sample of JSON records without depending on Spark's
  * private json inference internals. Types are merged/widened across the sample so that
  * heterogeneous records (e.g. a field that is a Long in one record and a Double in another)
  * still produce a usable, consistent schema.
  */
object SchemaInference {

  def inferFromRecords(records: Seq[JsonNode]): StructType = {
    if (records.isEmpty) StructType(Seq.empty)
    else records.map(inferFromNode).reduce(mergeStruct)
  }

  private def inferFromNode(node: JsonNode): StructType = node match {
    case obj: ObjectNode =>
      StructType(obj.fields().asScala.toSeq.map { entry =>
        StructField(entry.getKey, inferType(entry.getValue), nullable = true)
      })
    case _ => StructType(Seq.empty)
  }

  private def inferType(node: JsonNode): DataType = {
    if (node == null || node.isNull || node.isMissingNode) StringType
    else if (node.isTextual) StringType
    else if (node.isBoolean) BooleanType
    else if (node.isIntegralNumber) {
      if (node.canConvertToInt) IntegerType else LongType
    } else if (node.isFloatingPointNumber) DoubleType
    else if (node.isArray) {
      val arr = node.asInstanceOf[ArrayNode]
      val elementType =
        if (arr.size() == 0) StringType
        else (0 until arr.size()).map(i => inferType(arr.get(i))).reduce(mergeType)
      ArrayType(elementType, containsNull = true)
    } else if (node.isObject) inferFromNode(node)
    else StringType
  }

  private def mergeStruct(a: StructType, b: StructType): StructType = {
    val byName = scala.collection.mutable.LinkedHashMap[String, DataType]()
    a.fields.foreach(f => byName(f.name) = f.dataType)
    b.fields.foreach { f =>
      byName.get(f.name) match {
        case Some(existing) => byName(f.name) = mergeType(existing, f.dataType)
        case None            => byName(f.name) = f.dataType
      }
    }
    StructType(byName.map { case (name, dt) => StructField(name, dt, nullable = true) }.toSeq)
  }

  private def mergeType(a: DataType, b: DataType): DataType = {
    if (a == b) a
    else (a, b) match {
      case (IntegerType, LongType) | (LongType, IntegerType)                  => LongType
      case (IntegerType, DoubleType) | (DoubleType, IntegerType)              => DoubleType
      case (LongType, DoubleType) | (DoubleType, LongType)                   => DoubleType
      case (s1: StructType, s2: StructType)                                   => mergeStruct(s1, s2)
      case (ArrayType(e1, _), ArrayType(e2, _))                               => ArrayType(mergeType(e1, e2), containsNull = true)
      case (NullType, other)                                                  => other
      case (other, NullType)                                                  => other
      case _                                                                  => StringType
    }
  }
}
