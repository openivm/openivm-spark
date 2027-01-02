package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{ExprId, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationDef, Except, Intersect, LogicalPlan, Union, View}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.{MvMetadata, MvProjectionSource, PathInputs, StatementSnapshots, UsedAttributes}

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Try

/** The source columns a materialized view's query reads (#297). Its fingerprint covers only these, so a change to
  * a column no view reads, or to a column comment, leaves the view refreshable.
  */
private[spark] object SourceReadColumns {

  /** MV property: per source, the columns the query read and the columns the source had when it was recorded. */
  val Property = "_ivm_source_read_columns_v1"

  final case class Recorded(
      read: Map[String, Set[String]],
      columns: Map[String, Set[String]],
      order: Map[String, Seq[String]]
  )

  private val json = new ObjectMapper()

  private val ReferencedKey = "spark.openivm.test.referencedReadColumns"

  /** The columns of each source of `analyzed` that its result depends on: those an operator, a subquery or the output
    * uses, less those Spark's column pruning drops (#319). A column that a `SELECT *` in a CTE or a subquery brings in
    * and a later projection drops is not read. Sources are named as `collectSourceSchemas` names them.
    */
  def of(analyzed: LogicalPlan): Map[String, Set[String]] = {
    val referenced = referencedAttributes(analyzed)
    if (emulatesReferenced) columns(analyzed, referenced)
    else {
      val used = UsedAttributes(analyzed)
      columns(analyzed, id => referenced(id) && used(id))
    }
  }

  /** The columns of each source that an operator, a subquery or the output references, as engines before #319
    * recorded them. A set operation, a CTE definition and a `SELECT *` reference every column of their inputs.
    */
  def referenced(analyzed: LogicalPlan): Map[String, Set[String]] =
    columns(analyzed, referencedAttributes(analyzed))

  /** Runs `body` deriving read columns as engines before #319 did, to create views as they recorded them. */
  def withReferencedColumns[A](spark: SparkSession)(body: => A): A = {
    val previous = spark.sparkContext.getLocalProperty(ReferencedKey)
    spark.sparkContext.setLocalProperty(ReferencedKey, "true")
    try body
    finally spark.sparkContext.setLocalProperty(ReferencedKey, previous)
  }

  private def emulatesReferenced: Boolean =
    SparkSession.getActiveSession.exists(_.sparkContext.getLocalProperty(ReferencedKey) == "true")

  private def referencedAttributes(analyzed: LogicalPlan): collection.Set[ExprId] = {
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
    used
  }

  private def columns(analyzed: LogicalPlan, used: ExprId => Boolean): Map[String, Set[String]] =
    sources(analyzed).groupBy(_._1).map { case (name, leaves) =>
      name -> leaves.flatMap(_._2.output).filter(attribute => used(attribute.exprId)).map(_.name).toSet
    }

  private def sources(plan: LogicalPlan): Seq[(String, LogicalPlan)] = plan match {
    case view: View if MvProjectionSource.isProjection(view) => Seq(qualified(view.desc.identifier) -> view)
    case scan @ PathInputs.Scan(path)                        => Seq(PathInputs.name(path) -> scan)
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
      // Older writers sorted this array. Only a marked array witnesses the actual binding order.
      node.put("ordered", true)
      schemas.get(source).toSeq.flatMap(_.fieldNames).foreach(name => columns.add(name))
      val reads = node.putArray("read")
      names.toSeq.sorted.foreach(name => reads.add(name))
    }
    Map(Property -> json.writeValueAsString(root))
  }

  /** The columns `meta`'s query reads per source: as recorded at CREATE, else as its query reads them now. */
  def ofView(spark: SparkSession, meta: MvMetadata): Map[String, Set[String]] =
    recordedOr(meta, StatementSnapshots.analysis(spark, meta.querySql))

  /** The columns `meta` recorded its query reads per source, else those `analyzed` reads. */
  def recordedOr(meta: MvMetadata, analyzed: => LogicalPlan): Map[String, Set[String]] =
    recorded(meta).fold(of(analyzed))(_.read)

  /** The columns recorded for every source of `meta`, or `None` for a view recorded before they were. */
  def recorded(meta: MvMetadata): Option[Recorded] = recorded(meta.properties, meta.sourceTables)

  /** The columns `properties` record for every one of `sources`, or `None` when they record none for some. */
  def recorded(properties: Map[String, String], sources: Seq[String]): Option[Recorded] =
    properties.get(Property).flatMap { encoded =>
      Try {
        val root = json.readTree(encoded)
        val entries = root.fieldNames().asScala.toVector.map { source =>
          def names(key: String): Vector[String] = {
            val array = root.get(source).get(key)
            require(array != null && array.isArray, s"invalid $Property")
            array.elements().asScala.map(_.asText()).toVector
          }
          (source, names("read").toSet, names("columns"))
        }
        Recorded(
          entries.map(e => e._1 -> e._2).toMap,
          entries.map(e => e._1 -> e._3.toSet).toMap,
          entries.collect {
            case (source, _, order) if root.get(source).path("ordered").asBoolean(false) =>
              source -> order
          }.toMap
        )
      }.toOption.filter(_.read.keySet == sources.toSet)
    }
}
