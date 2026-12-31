package org.openivm.spark.common

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, Metadata, StructType}

import scala.jdk.CollectionConverters._

/** The parts of a source schema a materialized view depends on (#297). A view reads only some source columns, and
  * no row depends on a column comment.
  */
object SourceColumns {
  private val json = new ObjectMapper()

  /** `schema` without any column comment, nested ones included. A field without a comment keeps its metadata. */
  def withoutComments(schema: StructType): StructType = strip(schema).asInstanceOf[StructType]

  /** `metadata` without a column comment. */
  def withoutComment(metadata: Metadata): Metadata =
    if (metadata.contains("comment")) uncommented(metadata) else metadata

  /** The fields of `schema` named in `read`, in schema order; every field when `read` is unknown. */
  def readOnly(schema: StructType, read: Option[Set[String]]): StructType =
    read.fold(schema)(names => StructType(schema.fields.filter(field => names.contains(field.name))))

  private val IdentityKeys = Seq("delta.columnMapping.id", "delta.columnMapping.physicalName")

  /** `schema` with only each field's column-mapping identity as metadata, nested fields included. A column dropped
    * and added again under the same name and type gets a new identity, and every earlier row reads NULL for it.
    */
  def withIdentityOnly(schema: StructType): StructType = identityOnly(schema).asInstanceOf[StructType]

  /** `schema` with only logical names, types, and nullability; all field metadata is ignored. */
  def withoutFieldMetadata(schema: StructType): StructType = logicalOnly(schema).asInstanceOf[StructType]

  /** Whether any nested field carries a column-mapping identity. */
  def hasColumnMappingIdentity(schema: StructType): Boolean = containsIdentity(schema)

  private def identityOnly(dataType: DataType): DataType = dataType match {
    case struct: StructType =>
      StructType(struct.fields.map { field =>
        val node = json.readTree(field.metadata.json)
        val kept = json.createObjectNode()
        IdentityKeys.filter(node.has).foreach(key => kept.replace(key, node.get(key)))
        field.copy(dataType = identityOnly(field.dataType), metadata = Metadata.fromJson(json.writeValueAsString(kept)))
      })
    case array: ArrayType => array.copy(elementType = identityOnly(array.elementType))
    case map: MapType     => map.copy(keyType = identityOnly(map.keyType), valueType = identityOnly(map.valueType))
    case other            => other
  }

  private def logicalOnly(dataType: DataType): DataType = dataType match {
    case struct: StructType =>
      StructType(struct.fields.map { field =>
        field.copy(dataType = logicalOnly(field.dataType), metadata = Metadata.empty)
      })
    case array: ArrayType => array.copy(elementType = logicalOnly(array.elementType))
    case map: MapType     => map.copy(keyType = logicalOnly(map.keyType), valueType = logicalOnly(map.valueType))
    case other            => other
  }

  private def containsIdentity(dataType: DataType): Boolean = dataType match {
    case struct: StructType =>
      struct.fields.exists { field =>
        IdentityKeys.exists(field.metadata.contains) || containsIdentity(field.dataType)
      }
    case array: ArrayType => containsIdentity(array.elementType)
    case map: MapType     => containsIdentity(map.keyType) || containsIdentity(map.valueType)
    case _                => false
  }

  private def strip(dataType: DataType): DataType = dataType match {
    case struct: StructType =>
      StructType(struct.fields.map { field =>
        val metadata = if (field.metadata.contains("comment")) uncommented(field.metadata) else field.metadata
        field.copy(dataType = strip(field.dataType), metadata = metadata)
      })
    case array: ArrayType => array.copy(elementType = strip(array.elementType))
    case map: MapType     => map.copy(keyType = strip(map.keyType), valueType = strip(map.valueType))
    case other            => other
  }

  // Rebuilt in key order, so a hash of the JSON does not depend on how the commented metadata was built.
  private def uncommented(metadata: Metadata): Metadata = {
    val node   = json.readTree(metadata.json).asInstanceOf[ObjectNode]
    val sorted = json.createObjectNode()
    node
      .fieldNames()
      .asScala
      .toVector
      .filterNot(_ == "comment")
      .sorted
      .foreach(name => sorted.replace(name, node.get(name)))
    Metadata.fromJson(json.writeValueAsString(sorted))
  }
}
