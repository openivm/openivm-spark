package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.AliasIdentifier
import org.apache.spark.sql.catalyst.analysis.{
  CTESubstitution,
  EliminateSubqueryAliases,
  RelationTimeTravel,
  Star,
  UnresolvedRelation,
  UnresolvedSubqueryColumnAliases
}
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.catalyst.optimizer.{CollapseProject, InlineCTE, PushDownPredicates}
import org.apache.spark.sql.catalyst.plans.NaturalJoin
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Except,
  Filter,
  Intersect,
  Join,
  LocalRelation,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Union,
  UnresolvedWith
}
import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.{
  BatchVerdict,
  ChangeWatermark,
  DeltaCommitClassifier,
  DeltaHistoryCompat,
  DeltaTableVersion,
  MvCatalog,
  MvMetadata,
  MvProjectionSource,
  SourceColumns,
  StatementSnapshots
}

import scala.util.Try
import scala.util.control.NonFatal

/** Whether a materialized view's sources still have the columns it read when its fingerprint was recorded (#297). */
private[commands] object SourceFingerprint {

  sealed trait Verdict

  /** The sources are unchanged for the view, which reads `read` of them. Record `fingerprint` and `properties` once
    * the refresh succeeds.
    */
  final case class Current(fingerprint: String, properties: Map[String, String], read: Map[String, Set[String]])
      extends Verdict

  /** A column the view read changed; `fingerprint` is the one the sources have now. */
  final case class Changed(fingerprint: String) extends Verdict

  /** The query now reads columns of `source` that the view's fingerprint does not cover, e.g. through `SELECT *`. */
  final case class Widened(source: String, read: Set[String], now: Set[String]) extends Verdict

  /** The reason of a rebuild that adopts the new types of columns a view reads (#476). */
  val RetypedReason = "source_schema_changed"

  /** Whether a column `meta`'s view reads changed type, or a view it reads was created again, while every column it
    * read is still there, as Delta's type widening or a source rewritten with `overwriteSchema` leaves it. A refresh
    * that does not rebuild the view then refuses with INCOMPATIBLE_VIEW_SCHEMA_CHANGE and names REFRESH ... FULL,
    * which rebuilds it from its sources' current columns. The sources are read as CREATE recorded their fingerprint,
    * which every refresh of unchanged sources matches, and as the rebuild records it again.
    */
  def retyped(spark: SparkSession, meta: MvMetadata): Boolean =
    try {
      val analyzed               = StatementSnapshots.frame(spark, meta.querySql).queryExecution.analyzed
      val (names, schemas, _, _) = MvCommandHelper.collectSourceSchemas(analyzed)
      val identities = MvCommandHelper.computeUpstreamMvByQual(spark, names).map { case (source, view) =>
        source -> MvCatalog.mvIdentity(view)
      }
      verify(spark, meta, schemas, identities, () => analyzed) match {
        case Changed(_) =>
          SourceReadColumns
            .recorded(meta)
            .exists(_.read.forall { case (source, columns) =>
              schemas.get(source).exists(schema => columns.forall(c => schema.fieldNames.exists(_.equalsIgnoreCase(c))))
            })
        case _ => false
      }
    } catch { case NonFatal(_) => false }

  /** [[retyped]], when each source `meta`'s view reads is still the one it subscribed to, which an automatic rebuild
    * then reads. Its query binds to the sources CREATE recorded, with no session-local view in the way. A Delta table
    * is the whole table its name resolves to and, where CREATE recorded one, that physical table, or that table after
    * a whole-table replacement that gave it a new ID while it continued its Delta log from the version the view last
    * read, as dbt's CREATE OR REPLACE TABLE does and as a refresh reads it (#503). An upstream materialized view keeps
    * the backing table the view recorded, and its public relation is the projection CREATE generates over it. A
    * decoy, a source dropped and created again or a view of the same name proves nothing, so the refresh refuses or
    * completes as it would without the rebuild. An explicit REFRESH ... FULL does not ask.
    */
  def retypedCommitted(spark: SparkSession, meta: MvMetadata): Boolean =
    retyped(spark, meta) && committed(spark, meta)

  private def committed(spark: SparkSession, meta: MvMetadata): Boolean =
    try {
      def key(name: String) = MvCommandHelper.qualifiedSourceKey(spark, name)
      val read =
        MvCommandHelper.collectSourceSchemas(StatementSnapshots.frame(spark, meta.querySql).queryExecution.analyzed)._1
      val upstreams = MvCommandHelper.readMvDependencyMap(meta.properties).toOption
      upstreams.nonEmpty && read.map(key).toSet == meta.sourceTables.map(key).toSet && meta.sourceTables.forall {
        source =>
          val rows = spark.table(source)
          val plan = rows.queryExecution.analyzed
          val view = MvProjectionSource.projection(plan)
          val log  = DeltaTableVersion.registeredDeltaLogOption(view.fold(plan)(_.child))
          val live = log.map(l => (MvCommandHelper.normalizeDeltaPath(l.dataPath), l.update().metadata.id))
          upstreams.get.find(dep => key(dep.key) == key(source)) match {
            case Some(dep) =>
              live.contains((dep.deltaLogDataPath, dep.deltaTableMetadataId)) &&
              MvCatalog.lookupStored(spark, spark.sessionState.sqlParser.parseTableIdentifier(dep.key)).exists {
                upstream =>
                  MvCommandHelper.mvBackingIdentity(spark, upstream) == live &&
                  (if (upstream.usesBackingDataTable)
                     view.exists(PublicProjectionLayout.verdict(spark, _, upstream) == PublicProjectionLayout.Generated)
                   else view.isEmpty)
              }
            case None =>
              view.isEmpty && log.exists { l =>
                val end = StatementSnapshots.latest(l)
                Try(CdfCreateSnapshots.verifyProjectionFeed(source, rows, end, None)).isSuccess &&
                (CdfCreateSnapshots.replacedSources(spark, meta.properties, Seq(source)).isEmpty ||
                  meta.changeWatermarks.get(source).collect { case ChangeWatermark.DeltaVersion(v) => v }.exists {
                    start => CdfCreateSnapshots.replacedFrom(meta.properties, source, start, end).nonEmpty
                  })
              }
          }
      }
    } catch { case NonFatal(_) => false }

  /** Checks the `schemas` and upstream `identities` of `meta`'s sources against its fingerprint. `analyzed` is the
    * view's query analyzed now; it is needed only for a view recorded before its read columns were, when a source
    * gained a column, or to narrow read columns an older engine recorded. With `narrow` unset, a recorded read set
    * stays as it is, e.g. while a Delta subscription's identity covers it.
    */
  def verify(
      spark: SparkSession,
      meta: MvMetadata,
      schemas: Map[String, StructType],
      identities: Map[String, String],
      analyzed: () => LogicalPlan,
      narrow: Boolean = true
  ): Verdict = {
    val recorded = SourceReadColumns.recorded(meta)
    lazy val now = SourceReadColumns.of(analyzed()).filter { case (source, _) => schemas.contains(source) }
    lazy val legacyRead =
      try Some(now).filter(_.keySet == schemas.keySet)
      catch { case NonFatal(_) => None }
    val read        = recorded.map(_.read).orElse(legacyRead).getOrElse(Map.empty)
    val fingerprint = MvCatalog.schemaFingerprint(schemas, identities, read)
    if (fingerprint != meta.sourceSchemaFingerprint && !matches(spark, meta, schemas, identities, read))
      recorded
        .filter(_ => narrow)
        .flatMap(columns => narrowed(spark, meta, schemas, identities, columns.read, legacyRead))
        .getOrElse(Changed(fingerprint))
    else
      recorded match {
        case None =>
          Current(
            fingerprint,
            legacyRead.fold(Map.empty[String, String])(SourceReadColumns.properties(_, schemas)),
            read
          )
        case Some(columns) =>
          val gained = schemas.exists { case (source, schema) =>
            !schema.fieldNames.toSet.subsetOf(columns.columns.getOrElse(source, Set.empty))
          }
          val widened = if (gained) widening(columns, now) else None
          widened.getOrElse {
            val properties =
              if (gained || columns.order.keySet != read.keySet) SourceReadColumns.properties(read, schemas)
              else Map.empty[String, String]
            Current(fingerprint, properties, read)
          }
      }
  }

  // An engine before #319 recorded every column a `SELECT *` in a CTE or a subquery brought in. The query reads fewer,
  // `now`; fingerprint only those once they are proven unchanged since `recorded` was: some schema the sources had
  // then, read through `recorded`, fingerprints to the stored value and has the columns read `now` as they are.
  private def narrowed(
      spark: SparkSession,
      meta: MvMetadata,
      schemas: Map[String, StructType],
      identities: Map[String, String],
      recorded: Map[String, Set[String]],
      now: Option[Map[String, Set[String]]]
  ): Option[Verdict] =
    now
      .filter { read =>
        read != recorded && read.forall { case (source, names) => recorded.get(source).exists(names.subsetOf) } &&
        matches(spark, meta, schemas, identities, read, recorded)
      }
      .map(read =>
        Current(
          MvCatalog.schemaFingerprint(schemas, identities, read),
          SourceReadColumns.properties(read, schemas),
          read
        )
      )

  private def bindsByName(spark: SparkSession, meta: MvMetadata): Boolean = Try {
    def projecting(plan: LogicalPlan): Boolean = plan match {
      case _: Project | _: Aggregate       => true
      case node if node.children.size == 1 => projecting(node.children.head)
      case _                               => false
    }
    val query = spark.sessionState.sqlParser.parseQuery(meta.querySql)
    projecting(query) && !query
      .collectWithSubqueries {
        case _: Union | _: Except | _: Intersect | _: UnresolvedSubqueryColumnAliases | _: UnresolvedWith => true
        case j: Join if j.joinType.isInstanceOf[NaturalJoin]                                              => true
        case node => node.expressions.exists(_.exists(_.isInstanceOf[Star]))
      }
      .contains(true)
  }.getOrElse(false)

  // Both layouts project by name from identical slots. Collapse forwarding projections after analysis,
  // never run the full optimizer: it would reduce both empty stand-ins to an empty result.
  private def sameBinding(
      spark: SparkSession,
      meta: MvMetadata,
      schemas: Map[String, StructType],
      cursors: Map[String, Long],
      ends: Map[String, Snapshot],
      previous: Map[String, StructType]
  ): Boolean = Try {
    val parser = spark.sessionState.sqlParser
    // Fabric can report an internal database instead of the multipart name in the SQL.
    val parsed = CTESubstitution(parser.parsePlan(meta.querySql))
    val sources = parsed
      .collectWithSubqueries { case r: UnresolvedRelation => r.multipartIdentifier }
      .distinct
      .map { parts =>
        val ref     = parts.map(n => "`" + n.replace("`", "``") + "`").mkString(".")
        val log     = DeltaTableVersion.registeredDeltaLogOption(spark, ref)
        val matches = ends.collect { case (source, end) if log.exists(_.dataPath == end.deltaLog.dataPath) => source }
        // Multiple registrations of one table must describe the same cut and both layouts.
        if (matches.size > 1) {
          val evidence = matches.map { source =>
            val end     = ends(source)
            val current = schemas(source)
            (end.metadata.id, cursors(source), end.version, previous.getOrElse(source, current), current)
          }
          require(evidence.toSet.size == 1)
        }
        parts -> matches
      }
      .toMap
    require(previous.keySet.subsetOf(sources.values.flatten.toSet))

    // Project and Aggregate consume attributes by ID. Strip forwarding columns only below these
    // consumers, never across a set operation, DISTINCT or the query's positional output.
    def inputs(plan: LogicalPlan): LogicalPlan = plan match {
      case Project(columns, child) if columns.forall(_.isInstanceOf[AttributeReference]) => inputs(child)
      case filter: Filter                                                                => filter.mapChildren(inputs)
      case join: Join                                                                    => join.mapChildren(inputs)
      case _                                                                             => plan
    }
    def bind(layout: Map[String, StructType]): LogicalPlan = {
      val plan = parsed.transformUpWithSubqueries {
        case _: RelationTimeTravel => throw new IllegalArgumentException("Time travel input")
        case r: UnresolvedRelation if sources(r.multipartIdentifier).nonEmpty =>
          require(r.options.isEmpty && !r.isStreaming)
          val name   = r.multipartIdentifier
          val source = sources(name).head
          val schema = layout.getOrElse(source, schemas(source))
          val fields = (schemas(source).toSeq ++ previous.get(source).toSeq.flatMap(_.toSeq)).groupBy(_.name)
          val slots = fields.toSeq.sortBy(_._1).map { case (column, variants) =>
            require(variants.forall(_.dataType == variants.head.dataType))
            AttributeReference(column, variants.head.dataType)()
          }
          val byName   = slots.map(a => a.name -> a).toMap
          val relation = Project(schema.toSeq.map(f => byName(f.name)), LocalRelation(slots))
          SubqueryAlias(AliasIdentifier(name.last, name.dropRight(1)), relation)
      }
      val analyzed = spark.sessionState.executePlan(plan).analyzed
      val inlined  = EliminateSubqueryAliases(InlineCTE(alwaysInline = true)(analyzed))
      CollapseProject(PushDownPredicates(inlined)).transformUpWithSubqueries {
        case p: Project   => p.mapChildren(inputs)
        case a: Aggregate => a.mapChildren(inputs)
      }
    }
    val before = bind(previous)
    val after  = bind(Map.empty)
    before.schema == after.schema && before.sameResult(after)
  }.getOrElse(false)

  // A later UNSET can hide a takeover. Inspect only the pending interval, not its possibly expired baseline.
  def publicationInCut(end: Snapshot, start: Long, order: Option[Seq[String]]): Boolean = {
    if (end.metadata.configuration.contains(PublishedTable.Receipt)) return true
    if (start >= end.version || order.exists(_.sameElements(end.schema.fieldNames))) return false
    val commits = end.deltaLog.getChanges(start + 1L, failOnDataLoss = true)
    var version = start
    while (version < end.version) {
      if (!commits.hasNext) return true
      val (next, actions) = commits.next()
      if (
        next != version + 1L || actions.exists {
          case m: org.apache.spark.sql.delta.actions.Metadata => m.configuration.contains(PublishedTable.Receipt)
          case _                                              => false
        }
      ) return true
      version = next
    }
    false
  }

  // A positional alias can move to an unread column even when the projected fingerprint is identical.
  def requirePublicationOrder(
      spark: SparkSession,
      meta: MvMetadata,
      schemas: Map[String, StructType],
      cursors: Map[String, Long],
      ends: Map[String, Snapshot],
      orders: Map[String, Seq[String]]
  ): Unit = {
    if (bindsByName(spark, meta)) return
    val changed = ends.flatMap { case (source, end) =>
      val cursor = cursors.get(source)
      val order  = orders.get(source)
      if (
        !order.exists(_.sameElements(end.schema.fieldNames)) &&
        cursor.fold(order.nonEmpty && end.metadata.configuration.contains(PublishedTable.Receipt))(start =>
          start < end.version && publicationInCut(end, start, order)
        )
      ) {
        val was = cursor.flatMap(start => DeltaCommitClassifier.stateAt(end.deltaLog, start, end)).map(_.schema)
        if (!was.exists(_.fieldNames.sameElements(end.schema.fieldNames))) Some(source -> was) else None
      } else None
    }
    if (
      changed.nonEmpty && (changed.values.exists(_.isEmpty) ||
        !sameBinding(spark, meta, schemas, cursors, ends, changed.collect { case (name, Some(was)) => name -> was }))
    ) {
      val (source, schema) = changed.head
      val previous         = schema.map(_.fieldNames)
      val end              = ends(source)
      throw new org.apache.spark.sql.AnalysisException(
        "INCOMPATIBLE_VIEW_SCHEMA_CHANGE",
        Map(
          "viewName"    -> MvCommandHelper.sqlIdent(meta.name),
          "colName"     -> source,
          "expectedNum" -> previous.fold("unknown")(_.mkString("[", ", ", "]")),
          "actualCols"  -> end.schema.fieldNames.mkString("[", ", ", "]"),
          "suggestion"  -> "Recreate the materialized view to bind the new source column order"
        )
      )
    }
  }

  def publicationOrderMatches(
      spark: SparkSession,
      meta: MvMetadata,
      schemas: Map[String, StructType],
      identities: Map[String, String],
      read: Map[String, Set[String]],
      cursors: Map[String, Long],
      ends: Map[String, Snapshot]
  ): Boolean = Try {
    if (!bindsByName(spark, meta)) {
      val layouts = ends.flatMap { case (source, end) =>
        cursors
          .get(source)
          .filter(_ < end.version)
          .map(start => source -> StatementSnapshots.at(end.deltaLog, start).schema)
      }
      require(
        layouts.nonEmpty && sameBinding(spark, meta, schemas, cursors, ends, layouts),
        "Query may depend on source column order"
      )
    }
    val previous = schemas.map { case (source, schema) =>
      val compatible = for {
        columns <- read.get(source)
        end     <- ends.get(source)
        start   <- cursors.get(source) if start < end.version
        if CdfCreateSnapshots.trackedAtCreate(
          meta.properties,
          source,
          end.deltaLog.dataPath.toString,
          end.metadata.id,
          start
        )
        was = SourceColumns.readOnly(StatementSnapshots.at(end.deltaLog, start).schema, Some(columns))
        now = SourceColumns.readOnly(end.schema, Some(columns))
        if !was.fieldNames.sameElements(now.fieldNames)
        if was.fields.map(f => f.name -> f).toMap == now.fields.map(f => f.name -> f).toMap
        if SourceColumns.withoutFieldMetadata(now) == SourceColumns.withoutFieldMetadata(
          SourceColumns.readOnly(schema, Some(columns))
        )
        if DeltaCommitClassifier.checkedOverwrite(end, start) != BatchVerdict.Replace
      } yield was
      source -> compatible.getOrElse(schema)
    }
    MvCatalog.schemaFingerprint(previous, identities, read) == meta.sourceSchemaFingerprint
  }.getOrElse(false)

  /** The first source the query now reads more columns of than `meta` recorded, e.g. `SELECT *` over a source that
    * gained a column. `analyzed` is the view's query analyzed now.
    */
  def widened(meta: MvMetadata, analyzed: LogicalPlan): Option[Widened] =
    SourceReadColumns.recorded(meta).flatMap(recorded => widening(recorded, SourceReadColumns.of(analyzed)))

  private def widening(recorded: SourceReadColumns.Recorded, now: Map[String, Set[String]]): Option[Widened] =
    now.collectFirst {
      case (source, names) if recorded.read.get(source).exists(read => !names.subsetOf(read)) =>
        Widened(source, recorded.read(source), names)
    }

  /** [[MvCatalog.schemaFingerprintMatches]] for `meta`'s fingerprint. One recorded before it covered only the columns
    * a view reads covered every column with the comments it had then, and one an engine before #319 recorded covered
    * the wider `recorded` columns. Those may need a source's schema as the view last read it: at its CREATE snapshot
    * or Delta watermark, or when the view was created.
    */
  def matches(
      spark: SparkSession,
      meta: MvMetadata,
      schemas: Map[String, StructType],
      identities: Map[String, String],
      read: Map[String, Set[String]],
      recorded: Map[String, Set[String]] = Map.empty
  ): Boolean =
    MvCatalog.schemaFingerprintMatches(
      meta.sourceSchemaFingerprint,
      schemas,
      identities,
      read,
      schemas.keys.map(source => source -> history(spark, meta, source)).toMap,
      recorded
    )

  // Read from each source's Delta log: a Delta 3.2 DataFrameReader time-travel read keeps the live schema.
  private def history(spark: SparkSession, meta: MvMetadata, source: String): Seq[StructType] = {
    def attempt[A](value: => A): Option[A] =
      try Some(value)
      catch { case NonFatal(_) => None }
    attempt(DeltaTableVersion.registeredDeltaLogOption(spark, source)).flatten.toSeq.flatMap { log =>
      val created = meta.properties
        .get(CdfCreateSnapshots.Property)
        .flatMap(encoded => attempt(CdfCreateSnapshots.decode(encoded)))
        .toSeq
        .flatten
        .collect { case recorded if recorded.name == source => recorded.version }
      val consumed = meta.changeWatermarks.get(source).collect { case ChangeWatermark.DeltaVersion(v) => v }
      val versions = created ++ consumed ++ attempt(DeltaHistoryCompat.versionAt(log, meta.createdAt))
      versions.distinct.flatMap(version => attempt(DeltaTableVersion.schemaAt(spark, log, version)))
    }
  }
}
