package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.UserDefinedExpression
import org.apache.spark.sql.catalyst.plans.logical.{
  CTERelationRef,
  LeafNode,
  LocalRelation,
  LogicalPlan,
  OneRowRelation,
  View
}
import org.apache.spark.sql.delta.files.{TahoeFileIndex, TahoeLogFileIndex}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.openivm.spark.common.{DeltaTableVersion, MvMetadata}

import scala.util.control.NonFatal

/** Proof that a `REFRESH POLICY FULL` recompute would reproduce the view's rows: the physical
  * Delta identity and version of every table its query read, recorded after each recompute.
  */
private[commands] object FullSourceSnapshot {
  val Key          = "_ivm_full_source_snapshot"
  private val json = new ObjectMapper()

  final case class Source(name: String, path: String, tableId: String, version: Long)

  private def normalize(path: String): String = new Path(path).toUri.normalize().toString.stripSuffix("/")

  private def deltaScan(leaf: LogicalPlan): Option[TahoeFileIndex] = leaf match {
    case relation: LogicalRelation =>
      relation.relation match {
        case fs: HadoopFsRelation =>
          fs.location match {
            case index: TahoeFileIndex => Some(index)
            case _                     => None
          }
        case _ => None
      }
    case _ => None
  }

  /** Every Delta table the `analyzed` query reads, at the version it reads, or None when the query
    * reads anything else or its rows can change without a source commit. Taken before the recompute
    * reads its sources, so a concurrent commit leaves the snapshot behind the rows rather than ahead.
    */
  def capture(spark: SparkSession, sourceNames: Seq[String], analyzed: => LogicalPlan): Option[Seq[Source]] =
    try {
      val plan   = analyzed
      val leaves = plan.collectWithSubqueries { case leaf: LeafNode => leaf }
      val opaque = leaves.exists {
        case _: LocalRelation | _: OneRowRelation | _: CTERelationRef => false
        case leaf                                                     => deltaScan(leaf).isEmpty
      }
      // A view or function can be redefined without a commit to any table the query reads.
      val redefinable = plan.collectWithSubqueries {
        case view: View                                                                              => view
        case node if node.expressions.exists(_.find(_.isInstanceOf[UserDefinedExpression]).nonEmpty) => node
      }
      if (opaque || redefinable.nonEmpty || MvDeterminism.varyingExpressions(plan).nonEmpty) None
      else {
        val tracked = sourceNames.distinct.map { name =>
          val log = DeltaTableVersion
            .deltaLogOption(spark, name)
            .getOrElse(throw new IllegalStateException(s"$name is not a Delta table"))
          normalize(log.dataPath.toString) -> name
        }.toMap
        val scans = leaves.flatMap(deltaScan).groupBy(index => normalize(index.deltaLog.dataPath.toString))
        if (!tracked.keySet.subsetOf(scans.keySet)) None
        else
          Some(scans.toSeq.sortBy(_._1).map { case (path, indexes) =>
            val snapshot = indexes.head.deltaLog.update()
            val versions = indexes.map {
              case pinned: TahoeLogFileIndex => pinned.versionToUse.getOrElse(snapshot.version)
              case _                         => snapshot.version
            }.distinct
            require(snapshot.version >= 0L && versions.size == 1, s"$path has no single snapshot")
            require(indexes.forall(_.metadata.id == snapshot.metadata.id), s"$path changed Delta identity")
            Source(tracked.getOrElse(path, path), path, snapshot.metadata.id, versions.head)
          })
      }
    } catch { case NonFatal(_) => None }

  def encode(mvVersion: Long, sources: Seq[Source]): String = {
    val root = json.createObjectNode()
    root.put("v", 1)
    root.put("mv_version", mvVersion)
    val array = root.putArray("sources")
    sources.foreach { source =>
      val node = array.addObject()
      node.put("name", source.name)
      node.put("path", source.path)
      node.put("table_id", source.tableId)
      node.put("version", source.version)
    }
    json.writeValueAsString(root)
  }

  /** True only when the view still holds the rows of its last recompute and `query` would read
    * exactly the Delta tables, identities and versions that recompute read.
    */
  def unchanged(spark: SparkSession, meta: MvMetadata, query: => String): Boolean =
    try {
      meta.properties.get(Key).exists { encoded =>
        val root    = json.readTree(encoded)
        val sources = root.get("sources")
        require(root.get("v").asInt() == 1 && sources.isArray, "invalid FULL source snapshot")
        val recorded = (0 until sources.size()).map(i => sources.get(i)).map { node =>
          Source(
            node.get("name").asText(),
            node.get("path").asText(),
            node.get("table_id").asText(),
            node.get("version").asLong()
          )
        }
        val mvVersion = root.get("mv_version").asLong()
        mvVersion == meta.lastVersion && DeltaTableVersion.requireLatest(spark, meta.location) == mvVersion &&
        capture(spark, meta.sourceTables, spark.sql(query).queryExecution.analyzed).contains(recorded)
      }
    } catch { case NonFatal(_) => false }
}
