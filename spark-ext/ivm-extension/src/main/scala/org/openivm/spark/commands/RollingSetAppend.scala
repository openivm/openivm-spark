package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, CurrentDate, Literal}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.StringType
import org.openivm.spark.common.{CdfChangeBatch, DeltaPaths, DeltaTableVersion, MvMetadata, RewriteLineage}

import scala.util.Try

/** An append to a union of sets can only introduce new members. A constant
  * appended with UNION ALL is outside the set, even if its value collides
  * with a new member. Remove one copy of it before probing the previous set.
  */
private[commands] object RollingSetAppend {
  val Property = "_ivm_calendar_set"

  final case class Plan(
      members: LogicalPlan,
      constant: LogicalPlan,
      day: AppendOnlyProjection.DateSnapshot,
      snapshot: FullSourceSnapshot.Snapshot
  ) {
    def atVersion(version: Long): String = FullSourceSnapshot.encode(version, snapshot)

    def changes(
        spark: SparkSession,
        meta: MvMetadata,
        batches: Seq[CdfChangeBatch],
        locked: Set[(String, String)],
        read: CdfChangeBatch => Option[DataFrame]
    ): Option[DataFrame] = Try {
      val changes = batches.map(b => b.baseTable -> b).toMap
      require(changes.size == batches.size && changes.keySet.subsetOf(snapshot.sources.map(_.name).toSet))
      require(snapshot.sources.map(s => s.path -> s.tableId).toSet == locked)
      // A comment on an upstream view, or an edit of a column this view does not read, keeps its rows (#297).
      lazy val columns = SourceReadColumns.ofView(spark, meta)
      val previous = snapshot.sources.map { s =>
        changes.get(s.name).fold(s) { batch =>
          require(batch.hasBaseline && batch.endVersionInclusive == s.version)
          val log = DeltaTableVersion.deltaLogOption(spark, s.name).get
          CdfCreateSnapshots.verifyChanges(
            log,
            s.tableId,
            batch.startVersionExclusive,
            s.version,
            allowMaintenance = true,
            read = columns.get(s.name)
          )
          s.copy(version = batch.startVersionExclusive)
        }
      }
      require(
        meta.properties
          .get(Property)
          .exists(snapshot.copy(sources = previous).encodings(meta.lastVersion).contains)
      )
      val head = DeltaTableVersion.deltaLogOption(spark, meta.location).get.update()
      require(
        head.version == meta.lastVersion && meta.properties
          .get(MvMetadata.TargetDeltaTableIdKey)
          .contains(head.metadata.id)
      )
      val delta = AppendOnlyProjection
        .projectCdfUnionAppends(
          spark,
          members,
          meta.sourceTables,
          changes.map { case (s, b) => s -> read(b).get },
          Nil,
          preserveDistinct = true
        )
        .get
      val target = DeltaPaths
        .reader(spark)
        .option("ignoreMissingFiles", "false")
        .option("ignoreCorruptFiles", "false")
        .option("versionAsOf", meta.lastVersion)
        .load(meta.location)
      CdfCreateSnapshots.verifyRead(target, meta.name.table, meta.location, head.metadata.id, meta.lastVersion)
      require(
        target.schema.fields.map(f => f.name -> f.dataType).toSeq == delta.schema.fields
          .map(f => f.name -> f.dataType)
          .toSeq
      )
      val old      = target.exceptAll(StreamingDatasetAccess.ofRows(spark, constant))
      val equality = delta.columns.map(c => delta(c).eqNullSafe(old(c))).reduce(_ && _)
      delta.join(old, equality, "left_anti")
    }.toOption
  }

  // Every DISTINCT key must remain visible. Hashing or normalizing the key in
  // a replacement projection alone would conflate distinct inputs.
  private def exposesKeys(p: LogicalPlan, visible: Set[org.apache.spark.sql.catalyst.expressions.ExprId]): Boolean =
    p match {
      case d: Distinct      => d.output.forall(a => visible(a.exprId) && a.dataType == StringType)
      case a: SubqueryAlias => exposesKeys(a.child, visible)
      case f: Filter        => exposesKeys(f.child, visible)
      case p: Project =>
        val keys = p.projectList.collect {
          case a: Attribute if visible(a.exprId)               => a.exprId
          case a @ Alias(v: Attribute, _) if visible(a.exprId) => v.exprId
        }
        exposesKeys(p.child, keys.toSet)
      case _ => false
    }

  def candidate(spark: SparkSession, plan: LogicalPlan): Boolean =
    spark.sparkContext.getConf.getBoolean(AppendOnlyProjection.CdfUnionEnabledKey, true) &&
      plan.exists(_.isInstanceOf[Distinct]) &&
      plan.exists(_.expressions.exists(_.exists(_.isInstanceOf[CurrentDate])))

  def capture(
      spark: SparkSession,
      query: String,
      analyzed: LogicalPlan,
      inputs: CdfCreateSnapshots.Captured
  ): Option[Plan] = Try {
    if (!candidate(spark, analyzed)) None
    else {
      val day     = AppendOnlyProjection.dateSnapshot(spark, analyzed)
      val sources = inputs.sources.sortBy(_.name)
      for {
        plan  <- AppendOnlyProjection.freezeDateFilters(InlineCTE(alwaysInline = true)(analyzed), day)
        union <- Some(plan).collect { case u: Union if u.children.size == 2 && !u.byName && !u.allowMissingCol => u }
        members = union.children.head
        single <- Some(union.children.last).collect { case p: Project if p.child.isInstanceOf[OneRowRelation] => p }
        if single.projectList.forall { case Alias(_: Literal, _) => true; case _ => false }
        if union.output.forall(_.dataType == StringType) && exposesKeys(members, members.output.map(_.exprId).toSet)
        if sources.nonEmpty && sources.forall(_.tracked)
        signatures = (day.settings +: day.earlier).map(_ + ":" + day.day + ":" + RewriteLineage.sha256Utf8(query))
      } yield Plan(
        members,
        single,
        day,
        FullSourceSnapshot.Snapshot(
          signatures.head,
          sources.map(s => FullSourceSnapshot.Source(s.name, s.dataPath, s.tableId, s.version)),
          signatures.tail
        )
      )
    }
  }.toOption.flatten
}
