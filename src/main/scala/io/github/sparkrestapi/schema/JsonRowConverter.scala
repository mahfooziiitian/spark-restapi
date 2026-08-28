package io.github.sparkrestapi.schema

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.catalyst.util.{ArrayData, GenericArrayData}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

import scala.jdk.CollectionConverters._

/** Converts between Jackson `JsonNode`s and Spark's internal row/array representations according
  * to a `StructType`. Kept separate from `SchemaInference` so it can also be reused by the write
  * path (Internal representation -> JSON) with the mirrored `toJson` helpers.
  */
object JsonRowConverter {

  def toInternalRow(node: JsonNode, schema: StructType): InternalRow = {
    val values = schema.fields.map { field =>
      val child = if (node != null && node.has(field.name)) node.get(field.name) else null
      toValue(child, field.dataType)
    }
    new GenericInternalRow(values.asInstanceOf[Array[Any]])
  }

  private def toValue(node: JsonNode, dataType: DataType): Any = {
    if (node == null || node.isNull || node.isMissingNode) null
    else dataType match {
      case StringType  => UTF8String.fromString(if (node.isTextual) node.asText() else node.toString)
      case BooleanType => node.asBoolean()
      case IntegerType => node.asInt()
      case LongType    => node.asLong()
      case DoubleType  => node.asDouble()
      case FloatType   => node.asDouble().toFloat
      case ArrayType(elementType, _) =>
        val arr = node.asInstanceOf[ArrayNode]
        val values = (0 until arr.size()).map(i => toValue(arr.get(i), elementType)).toArray
        new GenericArrayData(values)
      case struct: StructType => toInternalRow(node, struct)
      case _ => UTF8String.fromString(node.toString)
    }
  }

  /** Serializes an InternalRow back into a Jackson JsonNode (ObjectNode) for the write path. */
  def toJsonNode(row: InternalRow, schema: StructType): ObjectNode = {
    val mapper = io.github.sparkrestapi.json.JsonPath.mapper
    val obj = mapper.createObjectNode()
    schema.fields.zipWithIndex.foreach { case (field, i) =>
      if (row.isNullAt(i)) obj.putNull(field.name)
      else putValue(obj, field.name, row.get(i, field.dataType), field.dataType)
    }
    obj
  }

  private def putValue(obj: ObjectNode, name: String, value: Any, dataType: DataType): Unit = {
    val mapper = io.github.sparkrestapi.json.JsonPath.mapper
    dataType match {
      case StringType  => obj.put(name, value.asInstanceOf[UTF8String].toString)
      case BooleanType => obj.put(name, value.asInstanceOf[Boolean])
      case IntegerType => obj.put(name, value.asInstanceOf[Int])
      case LongType    => obj.put(name, value.asInstanceOf[Long])
      case DoubleType  => obj.put(name, value.asInstanceOf[Double])
      case FloatType   => obj.put(name, value.asInstanceOf[Float])
      case ArrayType(elementType, _) =>
        val arrNode = obj.putArray(name)
        val arrData = value.asInstanceOf[ArrayData]
        (0 until arrData.numElements()).foreach { i =>
          if (arrData.isNullAt(i)) arrNode.addNull()
          else addArrayValue(arrNode, arrData.get(i, elementType), elementType)
        }
      case struct: StructType =>
        obj.set(name, toJsonNode(value.asInstanceOf[InternalRow], struct))
      case _ => obj.put(name, String.valueOf(value))
    }
  }

  private def addArrayValue(arr: ArrayNode, value: Any, dataType: DataType): Unit = dataType match {
    case StringType  => arr.add(value.asInstanceOf[UTF8String].toString)
    case BooleanType => arr.add(value.asInstanceOf[Boolean])
    case IntegerType => arr.add(value.asInstanceOf[Int])
    case LongType    => arr.add(value.asInstanceOf[Long])
    case DoubleType  => arr.add(value.asInstanceOf[Double])
    case FloatType   => arr.add(value.asInstanceOf[Float])
    case _           => arr.add(String.valueOf(value))
  }
}
