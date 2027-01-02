package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.{FunctionIdentifier, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.{
  CTESubstitution,
  FunctionRegistry,
  UnresolvedFunction,
  UnresolvedRelation
}
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.plans.logical.{
  CTERelationRef,
  LeafNode,
  LocalRelation,
  LogicalPlan,
  OneRowRelation,
  View
}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.files.TahoeLogFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.{DeltaTableVersion, SessionCatalogLookup, StatementRelations, StatementSnapshots}

import java.util.Locale
import scala.collection.mutable
import scala.util.Try

private[commands] object WindowAdmissionBindings {
  private final case class Table(registration: Seq[Any], path: String, id: String, schema: StructType)

  final class Live(spark: SparkSession) {
    private val names         = mutable.Map.empty[Seq[String], Option[TableIdentifier]]
    private val registrations = mutable.Map.empty[TableIdentifier, Option[Seq[Any]]]
    private val metadata      = mutable.Map.empty[String, (String, StructType)]

    private[WindowAdmissionBindings] def binds(name: Seq[String], found: TableIdentifier): Boolean = {
      val catalog = spark.sessionState.catalog
      val same    = spark.sessionState.conf.resolver
      val asked   = SessionCatalogLookup.sessionIdentifier(spark, name)
      name.nonEmpty && name.size <= 3 && same(name.last, found.table) &&
      !asked.exists(id => id.database.isEmpty && catalog.isTempView(id)) &&
      (asked.exists(id => found.database.exists(same(_, id.database.getOrElse(catalog.getCurrentDatabase)))) ||
        names
          .getOrElseUpdate(
            name, {
              val sql = name.map(p => s"`${p.replace("`", "``")}`").mkString(".")
              Try(spark.table(sql).queryExecution.analyzed).toOption
                .flatMap(WindowRefreshSources.identifier)
                .filter(_.catalog.forall(_.equalsIgnoreCase("spark_catalog")))
                .map(local)
            }
          )
          .contains(found))
    }

    private[WindowAdmissionBindings] def matches(tables: Map[TableIdentifier, Table]): Boolean = {
      val missing = tables.keysIterator.filterNot(registrations.contains).toVector
      if (missing.nonEmpty) {
        val live = DeltaTableVersion
          .registrations(spark, missing)
          .map { t =>
            local(t.identifier) -> StatementRelations.registration(t)
          }
          .toMap
        missing.foreach(id => registrations(id) = live.get(id))
      }
      tables.forall { case (id, saved) =>
        registrations(id).contains(saved.registration) &&
        metadata.getOrElseUpdate(
          saved.path, {
            val head = StatementSnapshots.latest(DeltaLog.forTable(spark, new Path(saved.path)))
            head.metadata.id -> head.schema
          }
        ) == (saved.id -> saved.schema)
      }
    }
  }

  final class Witness private[WindowAdmissionBindings] (
      names: Map[Seq[String], TableIdentifier],
      functions: Seq[FunctionIdentifier],
      tables: Map[TableIdentifier, Table]
  ) {
    def matches(spark: SparkSession, live: Live): Boolean =
      Try {
        functions.forall(builtin(spark, _)) &&
        names.forall { case (name, found) => live.binds(name, found) } && live.matches(tables)
      }.getOrElse(false)
  }

  def capture(spark: SparkSession, sql: String, analyzed: LogicalPlan, live: Live): Option[Witness] =
    Try {
      val parsed = CTESubstitution(spark.sessionState.sqlParser.parsePlan(sql))
      val calls  = parsed.flatMap(_.expressions.flatMap(_.collect { case f: UnresolvedFunction => f }))
      val functions = calls.map { f =>
        require(f.nameParts.size == 1)
        FunctionIdentifier(f.nameParts.head.toLowerCase(Locale.ROOT))
      }.distinct
      require(functions.forall(builtin(spark, _)))
      val names = parsed.collect { case t: UnresolvedRelation =>
        require(!t.isStreaming && t.options.isEmpty)
        t.multipartIdentifier
      }.distinct
      require(names.nonEmpty && !parsed.exists {
        case _: UnresolvedRelation | _: CTERelationRef | _: OneRowRelation | _: LocalRelation => false
        case n => n.isInstanceOf[LeafNode] || n.expressions.exists(SubqueryExpression.hasSubquery)
      })
      require(!analyzed.exists {
        case _: View => true
        case n =>
          n.expressions.exists(
            _.exists(e => e.isInstanceOf[SubqueryExpression] || FullSourceSnapshot.changesWithoutCommit(e))
          )
      })
      val reads = analyzed
        .collect {
          case r: LogicalRelation =>
            val table = r.catalogTable.get
            require(
              table.identifier.database.nonEmpty && table.identifier.catalog.forall(_.equalsIgnoreCase("spark_catalog"))
            )
            val files = r.relation match {
              case fs: HadoopFsRelation =>
                fs.location match {
                  case index: TahoeLogFileIndex if !index.isTimeTravelQuery => index
                  case _ => throw new IllegalArgumentException("not a current Delta scan")
                }
              case _ => throw new IllegalArgumentException("not a Delta file relation")
            }
            val snapshot = files.snapshotAtAnalysis
            Some(
              local(table.identifier) -> Table(
                StatementRelations.registration(table),
                files.deltaLog.dataPath.toString,
                snapshot.metadata.id,
                snapshot.metadata.schema
              )
            )
          case _: OneRowRelation | _: LocalRelation => None
          case _: LeafNode => throw new IllegalArgumentException("unsupported source in the analyzed definition")
        }
        .flatten
        .distinct
      val tables = reads.toMap
      require(tables.size == reads.size)
      val bound = names.map { name =>
        val found = tables.keys.filter(live.binds(name, _)).toSeq
        require(found.size == 1)
        name -> found.head
      }.toMap
      require(bound.values.toSet == tables.keySet)
      new Witness(bound, functions, tables)
    }.toOption

  private def local(id: TableIdentifier): TableIdentifier = TableIdentifier(id.table, id.database)

  private def builtin(spark: SparkSession, id: FunctionIdentifier): Boolean =
    FunctionRegistry.builtin.lookupFunctionBuilder(id).exists { builder =>
      spark.sessionState.functionRegistry.lookupFunctionBuilder(id).exists(_ eq builder)
    }
}
