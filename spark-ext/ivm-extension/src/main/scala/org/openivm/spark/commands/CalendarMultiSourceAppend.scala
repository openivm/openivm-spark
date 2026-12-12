package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, CurrentDate, Literal}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.LeftOuter
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.functions.{col, when, raise_error, lit}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.StringType
import org.openivm.spark.common.{
  BatchVerdict,
  CdfChangeBatch,
  CdfChangePropagation,
  DeltaTableVersion,
  MvMetadata,
  RewriteLineage
}

import scala.util.Try

/** Append across date-filtered sets or joins only while the evaluation day,
  * settings, source identities and target version all match the last write.
  */
private[commands] object CalendarMultiSourceAppend {
  val Property = "_ivm_calendar_sources"

  sealed trait Shape
  final case class Members(members: LogicalPlan, constant: LogicalPlan) extends Shape
  final case class Joined(query: LogicalPlan)                           extends Shape

  final case class Plan(
      shape: Shape,
      day: AppendOnlyProjection.DateSnapshot,
      snapshot: FullSourceSnapshot.Snapshot
  ) {
    def atVersion(version: Long): String = FullSourceSnapshot.encode(version, snapshot)
    def step: String = shape match {
      case _: Members => "calendar_set_append"
      case _: Joined  => "calendar_join_append"
    }

    def changes(
        spark: SparkSession,
        meta: MvMetadata,
        batches: Seq[CdfChangeBatch],
        locked: Set[(String, String)],
        verdicts: Map[String, BatchVerdict],
        read: CdfChangeBatch => Option[DataFrame],
        feed: CdfChangeBatch => DataFrame
    ): Option[DataFrame] = Try {
      val changes = batches.map(b => b.baseTable -> b).toMap
      require(changes.size == batches.size && changes.keySet.subsetOf(snapshot.sources.map(_.name).toSet))
      require(snapshot.sources.map(s => s.path -> s.tableId).toSet == locked)
      val previous = snapshot.sources.map { s =>
        changes.get(s.name).fold(s) { batch =>
          require(batch.hasBaseline && batch.endVersionInclusive == s.version)
          val log = DeltaTableVersion.deltaLogOption(spark, s.name).get
          CdfCreateSnapshots.verifyChanges(log, s.tableId, batch.startVersionExclusive, s.version)
          s.copy(version = batch.startVersionExclusive)
        }
      }
      require(
        meta.properties
          .get(Property)
          .contains(FullSourceSnapshot.encode(meta.lastVersion, snapshot.copy(sources = previous)))
      )
      val head = DeltaTableVersion.deltaLogOption(spark, meta.location).get.update()
      require(
        head.version == meta.lastVersion && meta.properties
          .get(MvMetadata.TargetDeltaTableIdKey)
          .contains(head.metadata.id)
      )
      def inserts(s: String) = {
        require(verdicts.get(s).contains(BatchVerdict.InsertOnly))
        read(changes(s)).get
      }
      val delta = shape match {
        case Members(members, _) =>
          AppendOnlyProjection
            .projectCdfUnionAppends(
              spark,
              members,
              meta.sourceTables,
              changes.keys.map(s => s -> inserts(s)).toMap,
              Nil,
              preserveDistinct = true
            )
            .get
        case Joined(plan) =>
          // Resolve the public source identifiers on the refresh query, not
          // the baseline's physically pinned Delta scans.
          val sourceOf = WindowRefreshSources.resolve(spark, meta.sourceTables).get
          def driver(p: LogicalPlan): Option[String] = sourceOf(p).orElse(p match {
            case j: Join if j.joinType == LeftOuter        => driver(j.left)
            case _: Project | _: Filter | _: SubqueryAlias => driver(p.children.head)
            case _                                         => None
          })
          val fact      = driver(plan).get
          lazy val used = CdfNetChangeGrouping.readColumns(plan, sourceOf, changes.keySet - fact)
          val rows = AppendOnlyProjection
            .projectCdfAppends(
              spark,
              plan,
              fact,
              inserts(fact),
              meta.sourceTables.filterNot(_ == fact)
            )
            .get
          // A rewritten dimension may change only attributes the join does not
          // read. Cancel both images on the complete projection, including all
          // predicates and payloads, before accepting it as an unchanged bag.
          for ((name, batch) <- changes if name != fact) {
            val raw  = feed(batch)
            val sign = CdfChangePropagation.SignColumn
            require(!raw.columns.exists(_.equalsIgnoreCase(sign)))
            val kind = col("_change_type")
            val signed = raw.withColumn(
              sign,
              when(kind.isin("insert", "update_postimage"), 1)
                .when(kind.isin("delete", "update_preimage"), -1)
                .otherwise(raise_error(lit("Unexpected CDF image")))
            )
            require(CdfNetChangeGrouping.projectionUnchanged(signed, used(name)))
          }
          rows
      }
      val target = spark.read
        .format("delta")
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
      shape match {
        case Members(_, constant) =>
          // The UNION ALL literal is outside the set. Remove exactly one copy
          // before probing, even if its value also occurs in the set.
          val old      = target.exceptAll(StreamingDatasetAccess.ofRows(spark, constant))
          val equality = delta.columns.map(c => delta(c).eqNullSafe(old(c))).reduce(_ && _)
          delta.join(old, equality, "left_anti")
        case _: Joined => delta
      }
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

  private def identify(spark: SparkSession, plan: LogicalPlan, sources: Seq[String]): Option[Shape] = {
    val conf = spark.sparkContext.getConf
    plan match {
      case u: Union
          if u.children.size == 2 && !u.byName && !u.allowMissingCol &&
            conf.getBoolean(AppendOnlyProjection.CdfUnionEnabledKey, false) =>
        val members = u.children.head
        u.children.last match {
          case single: Project
              if single.child.isInstanceOf[OneRowRelation] &&
                single.projectList.forall { case Alias(_: Literal, _) => true; case _ => false } &&
                u.output.forall(_.dataType == StringType) && exposesKeys(members, members.output.map(_.exprId).toSet) =>
            Some(Members(members, single))
          case _ => None
        }
      case _
          if sources.size > 1 && conf.getBoolean(AppendOnlyProjection.EnabledKey, false) &&
            plan.exists { case j: Join => j.joinType == LeftOuter; case _ => false } &&
            !plan.exists(p => p.isInstanceOf[Window] || p.isInstanceOf[Distinct] || p.isInstanceOf[Aggregate]) =>
        Some(Joined(plan))
      case _ => None
    }
  }

  def capture(
      spark: SparkSession,
      query: String,
      analyzed: LogicalPlan,
      inputs: CdfCreateSnapshots.Captured
  ): Option[Plan] = Try {
    if (
      spark.conf.get("spark.sql.files.ignoreMissingFiles", "false").toBoolean ||
      spark.conf.get("spark.sql.files.ignoreCorruptFiles", "false").toBoolean ||
      !analyzed.exists(p => p.isInstanceOf[Distinct] || p.isInstanceOf[Join]) ||
      !analyzed.exists(_.expressions.exists(_.exists(_.isInstanceOf[CurrentDate])))
    ) None
    else {
      val day     = AppendOnlyProjection.dateSnapshot(spark, analyzed)
      val sources = inputs.sources.sortBy(_.name)
      for {
        plan  <- AppendOnlyProjection.freezeDateFilters(InlineCTE(alwaysInline = true)(analyzed), day)
        shape <- identify(spark, plan, sources.map(_.name))
        if sources.nonEmpty && sources.forall(_.tracked)
        signature = day.settings + ":" + day.day + ":" + RewriteLineage.sha256Utf8(query)
      } yield Plan(
        shape,
        day,
        FullSourceSnapshot.Snapshot(
          signature,
          sources.map(s => FullSourceSnapshot.Source(s.name, s.dataPath, s.tableId, s.version))
        )
      )
    }
  }.toOption.flatten
}
