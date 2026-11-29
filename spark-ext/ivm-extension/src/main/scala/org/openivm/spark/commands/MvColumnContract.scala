package org.openivm.spark.commands

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.PublicOutputNames

private[commands] object MvColumnContract {
  val Property     = "openivm.contract.notNullColumns"
  private val json = new ObjectMapper()

  def resolve(
      spark: SparkSession,
      properties: Map[String, String],
      logical: StructType,
      physical: StructType,
      names: PublicOutputNames
  ): Set[String] = properties.get(Property).fold(Set.empty[String]) { raw =>
    val list = json
      .reader()
      .withFeatures(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
      .readTree(raw)
    require(list != null && list.isArray, s"$Property must be a JSON array of column names")
    val resolver = spark.sessionState.conf.resolver
    val columns = list
      .elements()
      .asScala
      .map { entry =>
        require(entry.isTextual && entry.textValue().trim.nonEmpty, s"$Property expects nonempty column names")
        val name    = names.physical(entry.textValue())
        val matches = physical.fieldNames.filter(resolver(_, name))
        require(
          logical.fieldNames.count(resolver(_, name)) == 1 && matches.length == 1,
          s"$Property column '${entry.textValue()}' must identify a unique materialized-view output"
        )
        matches.head
      }
      .toVector
    require(columns.distinct.size == columns.size, s"$Property contains duplicate columns")
    columns.toSet
  }

  def schemaClause(schema: StructType, required: Set[String]): String =
    schema.fields
      .map { field =>
        val name       = field.name.replace("`", "``")
        val constraint = if (required.contains(field.name)) " NOT NULL" else ""
        s"`$name` ${field.dataType.sql}$constraint"
      }
      .mkString(" (", ", ", ")")

  def verify(spark: SparkSession, location: String, required: Set[String], partitions: Seq[String]): Unit = {
    if (required.nonEmpty || partitions.nonEmpty) {
      val metadata = DeltaLog.forTable(spark, location).update().metadata
      val nullable = required.filterNot(name => metadata.schema.fields.exists(f => f.name == name && !f.nullable))
      require(nullable.isEmpty, s"Delta backing table lacks NOT NULL columns: ${nullable.toSeq.sorted.mkString(", ")}")
      if (partitions.nonEmpty) {
        val resolver = spark.sessionState.conf.resolver
        require(
          partitions.length == metadata.partitionColumns.length &&
            partitions.zip(metadata.partitionColumns).forall { case (a, b) => resolver(a, b) },
          s"Delta backing partition columns do not match the requested layout: ${partitions.mkString(", ")}"
        )
      }
    }
  }
}
