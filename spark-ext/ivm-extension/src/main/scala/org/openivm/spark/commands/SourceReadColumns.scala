package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{ExprId, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationDef, Except, Intersect, LogicalPlan, Union, View}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.{MvMetadata, MvProjectionSource}

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Try

/** The source columns a materialized view's query reads (#297). Its fingerprint covers only these, so a change to
  * a column no view reads, or to a column comment, leaves the view refreshable.
  */
private[spark] object SourceReadColumns {

  /** MV property: per source, the columns the query read and the columns the source had when it was recorded. */
  val Property = "_ivm_source_read_columns_v1"

  final case class Recorded(read: Map[String, Set[String]], columns: Map[String, Set[String]])

  private val json = new ObjectMapper()

  /** The columns of each source of `analyzed` that an operator, a subquery or the output uses. A set operation or a
    * CTE definition uses every column of its inputs. Sources are named as `collectSourceSchemas` names them.
    */
  def of(analyzed: LogicalPlan): Map[String, Set[String]] = {
    val used                            = mutable.HashSet.empty[ExprId]
    def useAll(plan: LogicalPlan): Unit = plan.output.foreach(attribute => used += attribute.exprId)
    useAll(analyzed)
    analyzed.collectWithSubqueries { case node => node }.foreach { node =>
      node.references.foreach(attribute => used += attribute.exprId)
      node match {
        case _: Union | _: Intersect | _: Except => node.children.foreach(useAll)
        case definition: CTERelationDef          => useAll(definition.child)
        case _                                   => ()
      }
      node.expressions.foreach(_.foreach {
        case subquery: SubqueryExpression => useAll(subquery.plan)
        case _                            => ()
      })
    }
    sources(analyzed).groupBy(_._1).map { case (name, leaves) =>
      name -> leaves.flatMap(_._2.output).filter(attribute => used(attribute.exprId)).map(_.name).toSet
    }
  }

  private def sources(plan: LogicalPlan): Seq[(String, LogicalPlan)] = plan match {
    case view: View if MvProjectionSource.isProjection(view) => Seq(qualified(view.desc.identifier) -> view)
    case relation: LogicalRelation if relation.catalogTable.isDefined =>
      Seq(qualified(relation.catalogTable.get.identifier) -> relation)
    case relation: DataSourceV2Relation if relation.identifier.isDefined =>
      val id = relation.identifier.get
      Seq((if (id.namespace().nonEmpty) (id.namespace() :+ id.name()).mkString(".") else id.name()) -> relation)
    case other =>
      (other.children ++ other.expressions.flatMap(_.collect { case subquery: SubqueryExpression => subquery.plan }))
        .flatMap(sources)
  }

  private def qualified(id: TableIdentifier): String = id.database.fold(id.table)(db => s"$db.${id.table}")

  /** The property recording `read` and the columns of `schemas`. */
  def properties(read: Map[String, Set[String]], schemas: Map[String, StructType]): Map[String, String] = {
    val root = json.createObjectNode()
    read.toSeq.sortBy(_._1).foreach { case (source, names) =>
      val node    = root.putObject(source)
      val columns = node.putArray("columns")
      schemas.get(source).toSeq.flatMap(_.fieldNames).sorted.foreach(name => columns.add(name))
      val reads = node.putArray("read")
      names.toSeq.sorted.foreach(name => reads.add(name))
    }
    Map(Property -> json.writeValueAsString(root))
  }

  /** The columns `meta`'s query reads per source: as recorded at CREATE, else as its query reads them now. */
  def ofView(spark: SparkSession, meta: MvMetadata): Map[String, Set[String]] =
    recorded(meta).fold(of(spark.sql(meta.querySql).queryExecution.analyzed))(_.read)

  /** The columns recorded for every source of `meta`, or `None` for a view recorded before they were. */
  def recorded(meta: MvMetadata): Option[Recorded] =
    meta.properties.get(Property).flatMap { encoded =>
      Try {
        val root = json.readTree(encoded)
        val entries = root.fieldNames().asScala.toVector.map { source =>
          def names(key: String): Set[String] = {
            val array = root.get(source).get(key)
            require(array != null && array.isArray, s"invalid $Property")
            array.elements().asScala.map(_.asText()).toSet
          }
          (source, names("read"), names("columns"))
        }
        Recorded(entries.map(e => e._1 -> e._2).toMap, entries.map(e => e._1 -> e._3).toMap)
      }.toOption.filter(_.read.keySet == meta.sourceTables.toSet)
    }
}
