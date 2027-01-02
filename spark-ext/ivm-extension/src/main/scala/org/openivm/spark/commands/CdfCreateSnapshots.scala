package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeReference,
  Cast,
  ExprId,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan, Project, SubqueryAlias, View, Window}
import org.apache.spark.sql.delta.{DeltaLog, DeltaTable, Snapshot}
import org.apache.spark.sql.delta.files.{TahoeFileIndex, TahoeLogFileIndex}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.functions.lit
import org.apache.spark.sql.types.{DataType, StructType}
import org.openivm.spark.common.{
  CdfChangeBatch,
  CdfChangePropagation,
  ChangeWatermark,
  DeltaSourceChanges,
  DeltaTableVersion,
  FeatureGate,
  MvMetadata,
  MvProjectionSource,
  PublicOutputNames,
  ReplacedTableIds,
  StatementSnapshots
}
import org.openivm.spark.compiler.SparkTimeTravelSql

import scala.util.Try

private[spark] object CdfCreateSnapshots {
  val Property     = "_ivm_cdf_create_snapshots_v1"
  private val json = new ObjectMapper()

  /** The error class of an INCREMENTAL STRICT refusal of a view with a source that is no longer the table it read and
    * that no replacement it can read as the difference of its rows connects to that table (#503).
    */
  val SourceReplacedErrorClass = "MATERIALIZED_VIEW_SOURCE_REPLACED"

  // One directory, however a location spells it. One without a scheme, as a view under a scheme-less managed root
  // records, is on the default file system, where Delta qualifies its logs and file indexes. An empty authority, as
  // in `file:///x`, is none: Delta writes that directory `file:/x`.
  private def path(value: String): String = {
    val raw = new org.apache.hadoop.fs.Path(value)
    val qualified =
      if (raw.toUri.getScheme != null) raw
      else
        SparkSession.getActiveSession
          .flatMap(spark => Try(raw.getFileSystem(spark.sessionState.newHadoopConf()).makeQualified(raw)).toOption)
          .getOrElse(raw)
    val uri = qualified.toUri.normalize()
    val canonical =
      if (uri.getScheme == null || uri.getRawAuthority != null) uri
      else new java.net.URI(uri.getScheme, null, uri.getPath, uri.getQuery, uri.getFragment)
    canonical.toString.stripSuffix("/")
  }

  /** Whether a relation in `plan`, or in a subquery of it, names `source` or reads its Delta table. A definition can
    * name a table only in a common table expression it never uses, which leaves no relation for it in the plan.
    */
  private[commands] def reads(plan: LogicalPlan, source: Source): Boolean = {
    def named(identifier: TableIdentifier): Boolean =
      identifier.database.fold(identifier.table)(db => s"$db.${identifier.table}").equalsIgnoreCase(source.name)
    plan
      .collectWithSubqueries {
        case relation: LogicalRelation =>
          relation.catalogTable.exists(table => named(table.identifier)) || (relation.relation match {
            case files: HadoopFsRelation =>
              files.location.rootPaths.exists(root => path(root.toString) == path(source.dataPath))
            case _ => false
          })
        case relation: HiveTableRelation => named(relation.tableMeta.identifier)
        case relation: DataSourceV2Relation =>
          relation.identifier.exists(id => (id.namespace :+ id.name).mkString(".").equalsIgnoreCase(source.name)) ||
          relation.table.name.equalsIgnoreCase(source.name)
        case view: View => named(view.desc.identifier)
      }
      .contains(true)
  }

  final case class Source(
      name: String,
      dataPath: String,
      tableId: String,
      version: Long,
      schema: StructType,
      tracked: Boolean
  )

  private[commands] def snapshotTempViewName(source: Source): String =
    "openivm_source_snapshot_" +
      MaintenanceBuild.sha256(Seq(path(source.dataPath), source.tableId, source.version.toString)).take(32)

  /** A snapshot of `source` that lacks a column the plan reads, or types it otherwise than the cut captured, as after
    * that column was retyped, renamed or dropped since the snapshot.
    */
  final class SchemaChanged(val source: String)
      extends IllegalArgumentException(s"CREATE source '$source' schema changed while capturing its snapshot")

  final class Captured private[CdfCreateSnapshots] (
      val sources: Seq[Source],
      locked: Map[String, CdfChangePropagation.ResolvedSource],
      val emptySources: Set[String] = Set.empty,
      retained: Map[String, () => DataFrame] = Map.empty,
      previous: Option[Captured] = None,
      // Sources read at a recorded data path, such as a VERSION AS OF pin's verified one, rather than by name.
      paths: Map[String, String] = Map.empty
  ) {
    def versions: Map[String, Long] = sources.filter(_.tracked).map(s => s.name -> s.version).toMap

    /** The data path and table ID each tracked source resolved to, as `MvCommandHelper.deltaPhysicalIdentity`. */
    private[commands] def identities: Map[String, (String, String)] =
      sources.filter(_.tracked).map(s => s.name -> (path(s.dataPath), s.tableId)).toMap

    private[commands] def withInputs(
        rows: Map[String, () => DataFrame],
        prior: Option[Captured] = None
    ): Captured =
      // A skipped delete can empty the Delta table while its retained rows still drive a future clock tick.
      new Captured(sources, locked, emptySources -- rows.keySet, rows, prior, paths)

    /** This cut with the input `name` read as `rows` and every other input read as before. */
    private[commands] def withInput(name: String, rows: () => DataFrame): Captured =
      new Captured(sources, locked, emptySources - name, retained + (name -> rows), previous, paths)

    private[commands] def readsOnlySnapshots: Boolean = retained.isEmpty

    private[commands] def hasLogicalInputs: Boolean = previous.nonEmpty

    private[commands] def snapshotsFor(names: Set[String]): Captured = {
      require(readsOnlySnapshots && !hasLogicalInputs, "Cannot narrow a logical input cut to physical snapshots")
      val selected = sources.filter(source => names(source.name))
      require(
        names.nonEmpty && selected.map(_.name).toSet == names && selected.size == names.size &&
          selected.forall(_.tracked),
        "Every selected input must have one captured Delta snapshot"
      )
      new Captured(
        selected,
        locked.filter { case (name, _) => names(name) },
        emptySources.intersect(names),
        paths = paths.filter { case (name, _) => names(name) }
      )
    }

    private[commands] def withSnapshot(source: Source): Captured = {
      require(
        readsOnlySnapshots && !hasLogicalInputs && source.tracked && source.version >= 0 &&
          !sources.exists(_.name == source.name),
        "Cannot append an ambiguous or logical source snapshot"
      )
      new Captured(sources :+ source, locked, emptySources, paths = paths)
    }

    private[commands] def emptyExactInput(spark: SparkSession, name: String): Boolean =
      !retained.contains(name) && sources.find(_.name == name).exists(s => readSnapshot(spark, s).isEmpty)

    def before(batches: Seq[CdfChangeBatch]): Captured =
      previous.getOrElse(atVersions(batches.map(b => b.baseTable -> b.startVersionExclusive).toMap))

    private[commands] def atSchema(source: Source): Captured = {
      require(sources.count(_.name == source.name) == 1)
      new Captured(sources.map(s => if (s.name == source.name) source else s), locked, paths = paths)
    }

    def atVersions(versions: Map[String, Long]): Captured =
      new Captured(sources.map(s => s.copy(version = versions.getOrElse(s.name, s.version))), locked, paths = paths)

    /** This cut with the table IDs a view last recorded for its sources, by name. A whole-table replacement since then
      * gave a source another; the source's history proves the replacement.
      */
    private[commands] def withTableIds(ids: Map[String, String]): Captured =
      new Captured(
        sources.map(s => ids.get(s.name).filter(_ => s.tracked).fold(s)(id => s.copy(tableId = id))),
        locked,
        emptySources,
        retained,
        previous,
        paths
      )

    // A clocked lookup may need the old side as well as its signed feed. Bind only
    // proven CDF inputs; never substitute a physical snapshot for a retained bag.
    def withCollectedHistory(spark: SparkSession, aged: Set[String]): Captured = {
      if (aged.isEmpty) return this
      val bound = sources.collect {
        case source if source.tracked && aged(source.name) && !retained.contains(source.name) =>
          source.name -> (() => {
            val log      = verifiedLog(spark, source)
            val snapshot = StatementSnapshots.at(log, source.version)
            require(
              snapshot.version == source.version &&
                ReplacedTableIds.matches(source.dataPath, source.tableId, source.version, snapshot.metadata.id),
              s"Invalid CDF before image for ${source.name} at ${source.version}"
            )
            val relation = log.createRelation(Nil, Some(snapshot), None, true)
            val rows     = org.apache.spark.sql.openivm.StreamingDatasetAccess.ofRows(spark, LogicalRelation(relation))
            verifyRead(rows, source.name, source.dataPath, source.tableId, source.version)
            rows
          })
      }.toMap
      new Captured(sources, locked, emptySources, retained ++ bound, previous, paths)
    }

    def properties: Map[String, String] = {
      val array = json.createArrayNode()
      sources.sortBy(_.name).foreach { source =>
        val node = array.addObject()
        node.put("source", source.name)
        node.put("path", source.dataPath)
        node.put("tableId", source.tableId)
        node.put("version", source.version)
        node.put("tracked", source.tracked)
      }
      val encoded = json.writeValueAsString(array)
      require(
        encoded.getBytes(java.nio.charset.StandardCharsets.UTF_8).length <= 65536,
        "CREATE source vector is too large"
      )
      Map(Property -> encoded)
    }

    /** Resolves every source by name again, over one reading of their catalog entries, and checks each in turn. */
    def verify(spark: SparkSession): Unit = {
      val logs = DeltaTableVersion.deltaLogOptions(spark, sources.map(reference))
      sources.foreach(source => verified(source, logs.get(reference(source))))
    }

    /** The log `source`'s name resolves to, or the log at the path the cut reads it at, provided it is still the
      * captured data path and table ID. A byte copy of the table elsewhere shares the table ID, so the ID alone does
      * not identify it.
      */
    private[commands] def verifiedLog(spark: SparkSession, source: Source): DeltaLog =
      verified(source, DeltaTableVersion.deltaLogOption(spark, reference(source)))

    /** What the cut resolves `source` by: the path it is read at, or its name. */
    private def reference(source: Source): String = paths.getOrElse(source.name, source.name)

    private def verified(source: Source, resolved: Option[DeltaLog]): DeltaLog = {
      val log = resolved.getOrElse {
        throw new IllegalStateException(s"CREATE source '${source.name}' no longer resolves to a Delta table")
      }
      val snapshot = StatementSnapshots.latest(log)
      if (
        path(log.dataPath.toString) != path(source.dataPath) ||
        snapshot.metadata.id != source.tableId || snapshot.version < source.version
      )
        throw new IllegalStateException(s"CREATE source '${source.name}' changed physical Delta identity")
      log
    }

    def initialRows(spark: SparkSession, plan: LogicalPlan, resolved: Map[String, DataFrame] = Map.empty): DataFrame =
      org.apache.spark.sql.openivm.StreamingDatasetAccess.ofRows(spark, bind(spark, plan, (_, _) => (), resolved))

    private[commands] def bind(
        spark: SparkSession,
        plan: LogicalPlan,
        onSource: (LogicalPlan, Source) => Unit,
        resolved: Map[String, DataFrame] = Map.empty,
        pinSmallInputs: Boolean = false
    ): LogicalPlan = {
      val local = pinSmallInputs && spark.sparkContext.isLocal
      val bindFiles = resolved.nonEmpty && FeatureGate.windowSnapshotCacheEnabled(spark) &&
        plan.exists(_.isInstanceOf[Window])
      // An earlier snapshot can lack a column the plan does not read, or type it differently, after that column was
      // added, renamed or dropped (#297). The plan never reads it, so it reads as NULL there.
      lazy val planReads = Try(SourceReadColumns.of(plan)).getOrElse(Map.empty[String, Set[String]])
      def withUnread(raw: DataFrame, source: Source): DataFrame =
        source.schema.fields
          .filter { field =>
            !raw.schema.fields.exists(f => f.name.equalsIgnoreCase(field.name) && f.dataType == field.dataType) &&
            planReads.get(source.name).exists(!_.exists(_.equalsIgnoreCase(field.name)))
          }
          .foldLeft(raw)((rows, field) => rows.withColumn(field.name, lit(null).cast(field.dataType)))
      val raws = sources.map { source =>
        val raw = retained.get(source.name).map(_()).getOrElse {
          val reader = readSnapshot(spark, source)
          if (local || (bindFiles && resolved.contains(source.name))) LockedDeltaScan.pinned(reader, source.version)
          else reader
        }
        source.name -> withUnread(raw, source)
      }.toMap
      val frames = sources.map { source =>
        val raw = raws(source.name)
        val schemaChanged = source.schema.fields.exists { field =>
          val matches = raw.schema.fields.filter(_.name.equalsIgnoreCase(field.name))
          matches.length != 1 || matches.head.dataType != field.dataType
        }
        val projection = resolved.get(source.name).orElse(locked.get(source.name).map(_.rows)) match {
          case Some(relation) => MvProjectionSource.projection(relation.queryExecution.analyzed)
          case None           => MvProjectionSource.projectionView(spark, source.name)
        }
        if (schemaChanged && projection.isEmpty) throw new SchemaChanged(source.name)
        source.name -> MvProjectionSource.project(
          raw,
          source.schema,
          names = projection.fold(PublicOutputNames.Empty)(view => PublicOutputNames.of(view.desc.properties))
        )
      }.toMap
      val used = scala.collection.mutable.Set.empty[String]
      def replace(original: LogicalPlan, source: Source): LogicalPlan = {
        val replacement = frames(source.name).queryExecution.analyzed
        require(original.output.size == replacement.output.size, s"CREATE source '${source.name}' schema changed")
        val columns = replacement.output.zip(original.output).map { case (read, expected) =>
          require(read.dataType == expected.dataType, s"CREATE source '${source.name}' schema changed")
          Alias(read, expected.name)(
            exprId = expected.exprId,
            qualifier = expected.qualifier,
            explicitMetadata = Some(expected.metadata)
          )
        }
        used += source.name
        val aligned = Project(columns, replacement)
        onSource(aligned, source)
        aligned
      }
      // A relation keeps its own backing columns: a public view that filters or limits its backing
      // table (HAVING, Top-K) reads more columns than the public schema.
      def pin(original: LogicalPlan, source: Source): LogicalPlan = {
        val replacement = raws(source.name).queryExecution.analyzed
        val columns = original.output.map { expected =>
          val read = replacement.output.filter(_.name.equalsIgnoreCase(expected.name))
          require(
            read.size == 1 && read.head.dataType == expected.dataType,
            s"CREATE source '${source.name}' schema changed"
          )
          Alias(read.head, expected.name)(
            exprId = expected.exprId,
            qualifier = expected.qualifier,
            explicitMetadata = Some(expected.metadata)
          )
        }
        used += source.name
        val aligned = Project(columns, replacement)
        // Range state reads a bound source's columns by position in its captured schema.
        if (
          original.output.size == source.schema.size && original.output.zip(source.schema.fields).forall {
            case (column, field) => column.name.equalsIgnoreCase(field.name) && column.dataType == field.dataType
          }
        ) onSource(aligned, source)
        aligned
      }
      def bind(current: LogicalPlan): LogicalPlan = current match {
        case view: View if MvProjectionSource.isProjection(view) =>
          val identifier = view.desc.identifier
          val name       = identifier.database.fold(identifier.table)(db => s"$db.${identifier.table}")
          val matches    = sources.filter(_.name.equalsIgnoreCase(name))
          require(matches.size == 1, s"CREATE public projection '$name' has no unique source snapshot")
          replace(view, matches.head)
        case logical: LogicalRelation =>
          val matches = logical.relation match {
            case relation: HadoopFsRelation =>
              relation.location match {
                case index: TahoeFileIndex =>
                  val atPath = sources.filter(s => path(s.dataPath) == path(index.deltaLog.dataPath.toString))
                  require(
                    atPath.isEmpty || atPath.forall(_.tableId == index.metadata.id),
                    "CREATE analyzed source changed physical Delta identity"
                  )
                  atPath
                case _ => Nil
              }
            case _ => Nil
          }
          if (matches.isEmpty) logical
          else {
            val catalogName = logical.catalogTable.map { table =>
              table.identifier.database.fold(table.identifier.table)(db => s"$db.${table.identifier.table}")
            }
            val named      = matches.filter(source => catalogName.exists(_.equalsIgnoreCase(source.name)))
            val candidates = if (named.nonEmpty) named else matches
            require(
              candidates.map(source => (source.version, source.schema)).distinct.size == 1,
              "CREATE source has conflicting snapshot versions or schemas"
            )
            used ++= candidates.map(_.name)
            pin(logical, candidates.head)
          }
        case other =>
          other.mapChildren(bind).transformExpressionsDown { case sub: SubqueryExpression =>
            sub.withNewPlan(bind(sub.plan))
          }
      }
      val bound = bind(plan)
      // A source the plan never reads has nothing to bind. One it reads through a relation the binding does not know
      // would read the live table instead of its snapshot.
      val unbound = sources.filter(s => !used.contains(s.name) && reads(plan, s))
      require(
        unbound.isEmpty,
        s"CREATE initial plan did not bind every source snapshot: ${unbound.map(_.name).mkString(", ")}"
      )
      bound
    }
  }

  private[commands] final class UnverifiedHistory(reason: String) extends IllegalArgumentException(reason)

  final case class ProjectedLayout(version: Long, columns: Seq[String])

  // CDF can resolve its columns against a later schema. Endpoint schemas
  // alone cannot prove there was no intervening rename or column remap.
  // Only the contiguous maintenance prefix is interchangeable with the
  // before image. A later OPTIMIZE must not hide an intervening change.
  // A reader of only the `read` columns also accepts a change to the others.
  // A reader that applies the change rows of every commit in the range can
  // also accept, with `keepContract`, a commit such as a RESTORE whose
  // metadata and protocol keep how those rows are read (#317).
  // The same holds for later commits when the reader is pinned to the earlier, collected snapshot.
  // A reader of the input only at `end`, with `startUnread`, takes the
  // metadata and protocol of `start` from the last version before the first
  // commit that changes them, or from `end` when none does, so the log need
  // not rebuild `start` (#437).
  // `observe` sees each commit of the range once it is verified, with the metadata in effect before it.
  def verifyChanges(
      log: org.apache.spark.sql.delta.DeltaLog,
      id: String,
      start: Long,
      end: Long,
      allowMaintenance: Boolean = false,
      layout: Option[ProjectedLayout] = None,
      remedy: String = "",
      read: Option[Set[String]] = None,
      keepContract: Boolean = false,
      startUnread: Boolean = false,
      replacementDiff: Boolean = false,
      observe: (org.apache.spark.sql.delta.actions.Metadata, Seq[org.apache.spark.sql.delta.actions.Action]) => Unit =
        (_, _) => ()
  ): Long = {
    import org.apache.spark.sql.delta.actions.{Action, CommitInfo, Metadata, Protocol}
    def verify(condition: Boolean, reason: => String): Unit =
      if (!condition) throw new UnverifiedHistory(reason + remedy)
    def commitRange = org.openivm.spark.common.InlineDeletionVectors.commits(log, start, end, failOnDataLoss = true)
    val listed      = if (startUnread && end > start) Some(commitRange.toVector) else None
    val baseline = listed.fold(start) { commits =>
      commits
        .collectFirst {
          case (version, actions) if actions.exists(a => a.isInstanceOf[Metadata] || a.isInstanceOf[Protocol]) =>
            version - 1L
        }
        .getOrElse(end)
    }
    val base = StatementSnapshots.at(log, baseline)
    // A whole-table replacement that continued the log can give the table its ID `id` after `start` (#503). No commit
    // through `baseline` changes the table's metadata, so it has the ID it had at `start`.
    val replaced = base.metadata.id != id || replacementDiff
    verify(
      base.version == baseline && ReplacedTableIds.matches(log.dataPath.toString, id, start, base.metadata.id) &&
        start <= end,
      s"Invalid Delta baseline at version $start"
    )
    // Only the latest switch is recorded. Earlier layout overwrites in the
    // registered public diff must preserve every binding and all non-schema metadata.
    def projectedChange(v: Long, next: Metadata, actions: Seq[Action]): Boolean = layout.exists { change =>
      val prior                = base.metadata
      def visible(m: Metadata) = m.schema.fields.filterNot(_.name.startsWith("openivm_"))
      val covered = v == change.version || (v < change.version && prior.partitionColumns.isEmpty &&
        DeltaSourceChanges.isLayoutOverwrite(actions) && visible(prior).sameElements(visible(next)))
      covered && change.version <= end && prior.copy(schemaString = next.schemaString) == next &&
      change.columns.nonEmpty && change.columns.forall { name =>
        val old = prior.schema.fields.filter(_.name.equalsIgnoreCase(name))
        old.length == 1 && next.schema.fields.filter(_.name.equalsIgnoreCase(name)).sameElements(old)
      }
    }
    var equivalent = start
    var previous   = base.metadata
    var protocol   = base.protocol
    if (end > start) {
      val commits = listed.fold(commitRange)(_.iterator)
      for (v <- start + 1L to end) {
        verify(commits.hasNext, s"Missing Delta version $v")
        val (observed, actions) = commits.next()
        verify(observed == v, s"Expected Delta version $v, found $observed")
        val maintenance =
          DeltaSourceChanges.preservesSnapshot(
            previous,
            actions,
            allowProperties = allowMaintenance,
            read = read,
            priorProtocol = Some(protocol)
          )
        val changed = actions.filter {
          case m: Metadata =>
            !projectedChange(v, m, actions) && !DeltaSourceChanges.neutralPublicationMetadata(previous, m)
          case _: Protocol => true
          case _           => false
        }
        // Every identity transition in the proven same-log interval must preserve the reader's other contracts.
        lazy val contract = DeltaSourceChanges.contractChanges(
          log,
          protocol,
          previous,
          actions.collect { case info: CommitInfo => info } ++ changed.map {
            case m: Metadata if replaced && m.id != previous.id => m.copy(id = previous.id)
            case other                                          => other
          },
          read,
          v
        )
        verify(
          maintenance || changed.isEmpty || (keepContract && contract.isEmpty),
          if (keepContract) s"Delta metadata or protocol change at version $v: ${contract.mkString("; ")}"
          else s"Unverified Delta metadata or protocol change at version $v"
        )
        observe(previous, actions)
        actions.collectFirst { case m: Metadata => m }.foreach(m => previous = m)
        actions.collectFirst { case p: Protocol => p }.foreach(p => protocol = p)
        if (allowMaintenance && maintenance && equivalent == v - 1L) equivalent = v
      }
      verify(previous.id == id, s"Delta table identity at version $end differs from the captured table")
    }
    equivalent
  }

  private[commands] def readSnapshot(spark: SparkSession, source: Source): DataFrame = {
    // At the version the statement already holds, read that snapshot as Delta's version read would, without resolving
    // the version again: that lists the log twice, once from its first commit.
    val reader =
      Try(StatementSnapshots.latest(DeltaLog.forTable(spark, new org.apache.hadoop.fs.Path(source.dataPath)))).toOption
        .filter(snapshot => snapshot.version == source.version && snapshot.metadata.id == source.tableId)
        .fold(
          spark.read
            .format("delta")
            .option("ignoreMissingFiles", "false")
            .option("ignoreCorruptFiles", "false")
            .option("versionAsOf", source.version)
            .load(source.dataPath)
        ) { snapshot =>
          val relation = snapshot.deltaLog.createRelation(Nil, Some(snapshot), None, true)
          org.apache.spark.sql.openivm.StreamingDatasetAccess.ofRows(spark, LogicalRelation(relation))
        }
    verifyRead(reader, source.name, source.dataPath, source.tableId, source.version)
    reader
  }

  def verifyRead(raw: DataFrame, name: String, location: String, id: String, version: Long): Unit = {
    val indexes = raw.queryExecution.analyzed.collect { case logical: LogicalRelation =>
      logical.relation match {
        case relation: HadoopFsRelation =>
          relation.location match {
            case index: TahoeLogFileIndex => Some(index)
            case _                        => None
          }
        case _ => None
      }
    }.flatten
    require(
      indexes.size == 1 && path(indexes.head.path.toString) == path(location) &&
        ReplacedTableIds.matches(location, id, version, indexes.head.metadata.id) &&
        indexes.head.versionToUse.contains(version),
      s"Source '${name}' did not bind the captured Delta snapshot"
    )
  }

  private def recordsFor(encoded: String): Seq[com.fasterxml.jackson.databind.JsonNode] = {
    require(
      encoded.getBytes(java.nio.charset.StandardCharsets.UTF_8).length <= 65536,
      "CREATE source vector is too large"
    )
    val nodes = json.readTree(encoded)
    require(nodes != null && nodes.isArray, "invalid CREATE source vector")
    (0 until nodes.size()).map(i => nodes.get(i))
  }

  def trackedAtCreate(
      properties: Map[String, String],
      name: String,
      location: String,
      id: String,
      through: Long
  ): Boolean =
    properties.get(Property).exists { encoded =>
      val matches = recordsFor(encoded).filter(_.path("source").asText() == name)
      matches.size == 1 && matches.forall { m =>
        m.path("tracked").isBoolean && m.path("tracked").asBoolean() &&
        m.path("version").isIntegralNumber && m.path("version").canConvertToLong &&
        m.path("version").asLong() >= 0L && m.path("version").asLong() <= through &&
        m.path("tableId").asText() == id && path(m.path("path").asText()) == path(location)
      }
    }

  /** `properties`' CREATE vector with `ids` as the table IDs of its tracked sources, by name, once a refresh proved
    * that whole-table replacements gave them those IDs; empty while every ID is unchanged.
    */
  private[commands] def adopt(properties: Map[String, String], ids: Map[String, String]): Map[String, String] =
    properties
      .get(Property)
      .map(decode)
      .filter(_.exists(r => r.tracked && ids.get(r.name).exists(_ != r.tableId)))
      .map { recorded =>
        val array = json.createArrayNode()
        recorded.foreach { r =>
          val node = array.addObject()
          node.put("source", r.name)
          node.put("path", r.dataPath)
          node.put("tableId", if (r.tracked) ids.getOrElse(r.name, r.tableId) else r.tableId)
          node.put("version", r.version)
          node.put("tracked", r.tracked)
        }
        Property -> json.writeValueAsString(array)
      }
      .toMap

  private[commands] def decode(encoded: String): Seq[Recorded] =
    recordsFor(encoded).map { node =>
      require(
        node.isObject && node.hasNonNull("source") && node.get("source").isTextual &&
          node.hasNonNull("path") && node.get("path").isTextual &&
          node.hasNonNull("tableId") && node.get("tableId").isTextual &&
          node.hasNonNull("version") && node.get("version").isIntegralNumber && node.get("version").canConvertToLong &&
          node.hasNonNull("tracked") && node.get("tracked").isBoolean,
        "invalid CREATE source identity"
      )
      Recorded(
        node.get("source").asText(),
        node.get("path").asText(),
        node.get("tableId").asText(),
        node.get("version").asLong(),
        node.get("tracked").asBoolean()
      )
    }

  /** Fails with [[CreateLoadInputs.Reason]] unless each source of the recovered CREATE vector in `properties` still
    * resolves to the Delta table and version it recorded; `remedy` tells the caller's user how to proceed.
    */
  def verifyRecovered(
      spark: SparkSession,
      properties: Map[String, String],
      sourceNames: Seq[String],
      remedy: String = ""
  ): Unit =
    properties.get(Property).foreach { encoded =>
      def stale(detail: String): Nothing =
        throw new IllegalStateException(
          s"$detail (reason=${CreateLoadInputs.Reason})" + (if (remedy.isEmpty) "" else s". $remedy")
        )
      val names = decode(encoded).map { case Recorded(name, dataPath, tableId, version, tracked) =>
        val log = DeltaTableVersion.deltaLogOption(spark, name).getOrElse {
          stale(s"Recovered CREATE source '$name' no longer resolves to a Delta table")
        }
        val snapshot = StatementSnapshots.latest(log)
        if (
          !(path(log.dataPath.toString) == path(dataPath) &&
            snapshot.metadata.id == tableId && version >= 0L && snapshot.version >= version &&
            (!tracked || !SourceHistory.changed(properties, name, snapshot, version)) &&
            (!tracked || properties
              .get(s"${MvMetadata.WatermarkKeyPrefix}$name")
              .contains(ChangeWatermark.DeltaVersion(version).encode)))
        ) stale(s"Recovered CREATE source '$name' does not match its saved physical snapshot")
        name -> tracked
      }
      if (
        names.map(_._1).distinct.size != names.size || names.collect { case (name, true) =>
          name
        }.toSet != sourceNames.toSet
      ) stale("CREATE source vector changed")
    }

  def capture(
      spark: SparkSession,
      sourceNames: Seq[String],
      schemas: Map[String, StructType],
      pins: Seq[SparkTimeTravelSql.ResolvedSnapshotPin],
      analyzedInitial: LogicalPlan,
      locked: Map[String, CdfChangePropagation.ResolvedSource] = Map.empty,
      collected: Map[String, Snapshot] = Map.empty,
      paths: Map[String, String] = Map.empty
  ): Captured = {
    def scans(plan: LogicalPlan): Seq[(LogicalRelation, TahoeFileIndex)] = {
      val local = plan match {
        case logical: LogicalRelation =>
          logical.relation match {
            case relation: HadoopFsRelation =>
              relation.location match {
                case index: TahoeFileIndex => Seq(logical -> index)
                case _                     => Nil
              }
            case _ => Nil
          }
        case _ => Nil
      }
      local ++ (plan.children ++ plan.expressions.flatMap(_.collect { case sub: SubqueryExpression => sub.plan }))
        .flatMap(scans)
    }
    val allScans = scans(analyzedInitial)
    val pinnedScans = allScans.flatMap { case (_, index) =>
      index match {
        case timeTravel: TahoeLogFileIndex =>
          timeTravel.versionToUse.toSeq.map(version => path(timeTravel.path.toString) -> version)
        case _ => Nil
      }
    }
    // An absence of data files is a proof for this exact version only.
    // Recovered snapshots and before-images deliberately start without it.
    val empty = Set.newBuilder[String]
    // Every name is resolved over one reading of their catalog entries.
    val resolved = DeltaTableVersion.deltaLogOptions(
      spark,
      sourceNames.filterNot(locked.contains).map(name => paths.getOrElse(name, name))
    )
    val trackedSources = sourceNames.distinct.map { name =>
      // A refresh may already hold the upstream MV lock and the exact
      // physical log. Check its current version before binding the read.
      val held = locked.get(name)
      // A source read at a recorded path keeps that table even if its name now resolves to another one.
      val log = held.map(_.log).orElse(resolved.get(paths.getOrElse(name, name))).getOrElse {
        throw new IllegalStateException(s"CREATE source '$name' has no readable Delta log")
      }
      val head = StatementSnapshots.latest(log)
      require(head.version >= 0L, s"CREATE source '$name' has no committed Delta snapshot")
      require(held.forall(_.version == head.version), s"Locked source '$name' advanced during capture")
      // A commit after change collection belongs to the next refresh. Bind the read to the
      // collected snapshot of the same table instead of the latest version.
      val snapshot = collected.get(name).fold(head) { end =>
        require(
          held.isEmpty && path(log.dataPath.toString) == path(end.deltaLog.dataPath.toString) &&
            head.metadata.id == end.metadata.id && end.version >= 0L && head.version >= end.version,
          s"Source '$name' no longer matches its collected Delta version ${end.version}"
        )
        // Delta can resolve a bounded change read against a later schema. Prove the newer
        // commits keep the collected schema and protocol.
        if (head.version > end.version)
          verifyChanges(log, end.metadata.id, end.version, head.version, allowMaintenance = true, keepContract = true)
        end
      }
      val sourcePins = pins.filter(_.emitsResolved == name)
      sourcePins.foreach { pin =>
        require(
          path(MvCommandHelper.normalizedDeltaPath(pin.operationalSource.deltaLogDataPath).toString) ==
            path(log.dataPath.toString) && pin.operationalSource.deltaTableMetadataId == snapshot.metadata.id,
          s"CREATE pinned source '$name' changed physical Delta identity"
        )
      }
      val version =
        if (sourcePins.isEmpty) snapshot.version
        else {
          val versions = pinnedScans.collect {
            case (scanPath, v) if scanPath == path(log.dataPath.toString) => v
          }.distinct
          require(versions.size == 1, s"CREATE pinned source '$name' has no uniquely resolved physical snapshot")
          versions.head
        }
      if (version == snapshot.version && snapshot.checksumOpt.exists(_.numFiles == 0L)) empty += name
      Source(name, log.dataPath.toString, snapshot.metadata.id, version, schemas(name), tracked = true)
    }
    val untracked = allScans
      .filterNot { case (_, index) =>
        trackedSources.exists(s => path(s.dataPath) == path(index.deltaLog.dataPath.toString))
      }
      .groupBy { case (_, index) => path(index.deltaLog.dataPath.toString) }
      .toSeq
      .map { case (_, entries) =>
        val (logical, index) = entries.head
        val snapshot         = StatementSnapshots.latest(index.deltaLog)
        val versions = entries.map { case (_, scan) =>
          require(scan.metadata.id == snapshot.metadata.id, "CREATE untracked source changed physical Delta identity")
          scan match {
            case timeTravel: TahoeLogFileIndex => timeTravel.versionToUse.getOrElse(snapshot.version)
            case _                             => snapshot.version
          }
        }.distinct
        require(versions.size == 1, "CREATE untracked source has conflicting snapshot versions")
        val dataPath = index.deltaLog.dataPath.toString
        Source(dataPath, dataPath, snapshot.metadata.id, versions.head, logical.schema, tracked = false)
      }
    new Captured(trackedSources ++ untracked, locked, empty.result(), paths = paths)
  }

  /** The recorded data path and table ID of each tracked source, by lower-case name. */
  private def recordedIdentities(properties: Map[String, String]): Map[String, (String, String)] =
    properties.get(Property).fold(Map.empty[String, (String, String)]) { encoded =>
      val nodes = json.readTree(encoded)
      require(nodes != null && nodes.isArray, "invalid CREATE source vector")
      (0 until nodes.size())
        .map(i => nodes.get(i))
        .collect {
          case node if node.path("tracked").asBoolean(false) =>
            node.path("source").asText().toLowerCase(java.util.Locale.ROOT) ->
              (node.path("path").asText(), node.path("tableId").asText())
        }
        .toMap
    }

  /** Current versions of the tracked `sources` that are no longer the physical Delta table the view recorded
    * (same data path and table ID). Views without a recorded vector report none. A `collected` snapshot is the
    * table the refresh reads, so it is checked instead of the table the name resolves to now.
    */
  def replacedSources(
      spark: SparkSession,
      properties: Map[String, String],
      sources: Seq[String],
      locked: Map[String, CdfChangePropagation.ResolvedSource] = Map.empty,
      collected: Map[String, Snapshot] = Map.empty
  ): Map[String, Long] = {
    val recorded = recordedIdentities(properties)
    val direct = sources.filter(s =>
      !locked.contains(s) && !collected.contains(s) && recorded.contains(s.toLowerCase(java.util.Locale.ROOT))
    )
    val logs = DeltaTableVersion.catalogLogs(spark, direct)
    sources.flatMap { source =>
      recorded.get(source.toLowerCase(java.util.Locale.ROOT)).flatMap { case (dataPath, tableId) =>
        // The upstream read lock covers both change collection and this check.
        // Refresh the log and compare both identities even on a locked source.
        collected
          .get(source)
          .orElse(
            locked
              .get(source)
              .map(_.log)
              .orElse(logs.get(source))
              .orElse(DeltaTableVersion.deltaLogOption(spark, source))
              .map(StatementSnapshots.latest)
          )
          .flatMap { snapshot =>
            val replaced =
              path(snapshot.deltaLog.dataPath.toString) != path(dataPath) || snapshot.metadata.id != tableId
            if (replaced && snapshot.version >= 0L) Some(source -> snapshot.version) else None
          }
      }
    }.toMap
  }

  /** The table ID `properties` recorded for the tracked `source` when `end`, the snapshot a refresh reads it at, is a
    * whole-table replacement of that table that continued its Delta log at the same location after `start`, the
    * version the view last read, as CREATE OR REPLACE TABLE is when it gives the table a new ID (#503). `None` for a
    * table with the recorded ID, at another location, or dropped and created again, whose log no longer holds `start`
    * under the recorded ID.
    */
  def replacedFrom(properties: Map[String, String], source: String, start: Long, end: Snapshot): Option[String] =
    recordedIdentities(properties).get(source.toLowerCase(java.util.Locale.ROOT)).collect {
      case (dataPath, tableId)
          if path(dataPath) == path(end.deltaLog.dataPath.toString) &&
            DeltaSourceChanges.replacedFrom(tableId, start, end) =>
        tableId
    }

  /** Why the tracked `source`, which a refresh reads at `end`, is no longer the table `properties` recorded, for its
    * refusal: it is at another location, it was dropped and created again, or a whole-table replacement gave it a new
    * ID that the refresh cannot read as the difference of its rows, `because` (#503). `start` is the version the view
    * last read.
    */
  def identityChange(
      properties: Map[String, String],
      source: String,
      start: Option[Long],
      end: Snapshot,
      because: => String
  ): String =
    recordedIdentities(properties).get(source.toLowerCase(java.util.Locale.ROOT)).fold("the view recorded no table") {
      case (dataPath, tableId) =>
        val now = end.metadata.id
        if (path(dataPath) != path(end.deltaLog.dataPath.toString))
          s"it is now the Delta table at ${end.deltaLog.dataPath}, not the one at $dataPath that the view read"
        else
          start.filter(_ >= 0L) match {
            case None => s"it now has table ID $now, not $tableId, and the view recorded no version of it to compare"
            case Some(version) =>
              Try(StatementSnapshots.at(end.deltaLog, version)).toOption.filter(_.version == version) match {
                case Some(read) if read.metadata.id == tableId =>
                  s"a whole-table replacement after version $version, which the view last read, gave it table ID " +
                    s"$now, and $because"
                case Some(read) =>
                  s"version $version of its Delta log, which the view last read, belongs to table ID " +
                    s"${read.metadata.id}, not $tableId: it was dropped and created again, and no commit connects " +
                    "the two tables"
                case None =>
                  s"its Delta log no longer holds version $version, which the view last read under table ID $tableId: " +
                    "it was dropped and created again, or log cleanup removed that version"
              }
          }
    }

  /** `properties`' CREATE vector with the table ID each tracked source has at its cursor in `to`, for each one that a
    * whole-table replacement which continued its Delta log gave a new ID after its cursor in `from` (see
    * [[replacedFrom]]); empty when none did.
    */
  private[commands] def adoptReplaced(
      spark: SparkSession,
      properties: Map[String, String],
      from: Map[String, Long],
      to: Map[String, Long]
  ): Map[String, String] = {
    val ids = properties
      .get(Property)
      .toSeq
      .flatMap(decode)
      .flatMap { recorded =>
        for {
          start <- from.get(recorded.name)
          end   <- to.get(recorded.name) if recorded.tracked && end > start
          log   <- Try(DeltaTableVersion.deltaLogOption(spark, recorded.name)).toOption.flatten
          found <- Try(StatementSnapshots.at(log, end)).toOption
          if found.version == end && replacedFrom(properties, recorded.name, start, found).nonEmpty
        } yield recorded.name -> found.metadata.id
      }
      .toMap
    if (ids.isEmpty) Map.empty else adopt(properties, ids)
  }

  /** Reading CDF by path bypasses the named relation. Only a whole scan or the public projection
    * reapplied by MvProjectionSource can supply that feed. A view marker alone does not prove its body.
    */
  def verifyProjectionFeed(name: String, rows: DataFrame, end: Snapshot, upstream: => Option[MvMetadata]): Unit = {
    val plan  = rows.queryExecution.analyzed
    val view  = MvProjectionSource.projection(plan)
    val names = MvProjectionSource.outputNames(plan)
    def unalias(node: LogicalPlan): LogicalPlan = node match {
      case alias: SubqueryAlias => unalias(alias.child)
      case other                => other
    }
    def forwards(p: Project): Boolean = {
      val backing = unalias(p.child).isInstanceOf[LogicalRelation]
      p.projectList.forall { column =>
        val value = column match {
          case a: Alias => a.child
          case other    => other
        }
        val input = value match {
          case c: Cast if c.child.dataType == c.dataType => c.child
          case c: Cast if backing =>
            val zone = rows.sparkSession.sessionState.conf.sessionLocalTimeZone
            if (c.semanticEquals(Cast(c.child, column.dataType, Some(zone)))) c.child else c
          case other => other
        }
        val expected = if (backing) names.physical(column.name) else column.name
        input match {
          case a: Attribute => a.name.equalsIgnoreCase(expected) && p.child.outputSet.contains(a)
          case _            => false
        }
      }
    }
    def scan(node: LogicalPlan): Option[TahoeLogFileIndex] = unalias(node) match {
      case p: Project if view.nonEmpty && forwards(p) => scan(p.child)
      case leaf: LogicalRelation if !leaf.isStreaming =>
        leaf match {
          case DeltaTable(index: TahoeLogFileIndex)
              if index.partitionFilters.isEmpty && index.versionToUse.isEmpty &&
                path(index.path.toString) == path(index.deltaLog.dataPath.toString) =>
            Some(index)
          case _ => None
        }
      case _ => None
    }
    val certified = view.forall { _ =>
      upstream.exists(m =>
        m.usesBackingDataTable &&
          m.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(end.metadata.id) &&
          PublicOutputNames.of(m.properties) == names
      )
    }
    val index = scan(view.fold(plan)(_.child))
    require(
      certified && index.nonEmpty,
      s"CDF source '$name' must be a whole Delta relation or a verified public MV projection"
    )
    require(
      index.exists(i =>
        path(i.deltaLog.dataPath.toString) == path(end.deltaLog.dataPath.toString) &&
          i.metadata.id == end.metadata.id
      ),
      s"CDF input '$name' changed physical identity after collection"
    )
  }

  /** Whether `actual` is exactly `expected` over the same whole, live Delta scan collected at `end`. Both
    * plans are compared below their view and alias wrappers, with the scan replaced by its column positions,
    * so a substituted filter, limit, cast or column mapping never matches.
    */
  def sameWrapper(actual: DataFrame, expected: DataFrame, end: Snapshot): Boolean = {
    def forwarding(p: Project): Boolean =
      p.projectList.length == p.child.output.length && p.projectList.zip(p.child.output).forall {
        case (Alias(c: Cast, name), input) =>
          c.child.semanticEquals(input) && c.dataType == input.dataType && name == input.name
        case (Alias(a: Attribute, name), input) => a.semanticEquals(input) && name == input.name
        case (a: Attribute, input)              => a.semanticEquals(input)
        case _                                  => false
      }
    // Only the outermost wrappers are dropped: nothing above them refers to their output.
    def strip(plan: LogicalPlan): LogicalPlan = plan match {
      case v: View                     => strip(v.child)
      case a: SubqueryAlias            => strip(a.child)
      case p: Project if forwarding(p) => strip(p.child)
      case other                       => other
    }
    def scan(plan: LogicalPlan): Option[LogicalRelation] = plan.collectLeaves() match {
      case Seq(leaf: LogicalRelation) if !leaf.isStreaming =>
        leaf match {
          case DeltaTable(index: TahoeLogFileIndex)
              if index.partitionFilters.isEmpty && index.versionToUse.isEmpty &&
                path(index.path.toString) == path(index.deltaLog.dataPath.toString) &&
                path(index.deltaLog.dataPath.toString) == path(end.deltaLog.dataPath.toString) &&
                index.metadata.id == end.metadata.id =>
            Some(leaf)
          case _ => None
        }
      case _ => None
    }
    def normalized(plan: LogicalPlan): Option[LogicalPlan] =
      scan(plan).filterNot(_ => plan.find(_.expressions.exists(SubqueryExpression.hasSubquery)).nonEmpty).map { leaf =>
        val ids = leaf.output.map(_.exprId).zipWithIndex.toMap
        strip(plan)
          .transformUp {
            case a: SubqueryAlias   => a.child
            case v: View            => v.child
            case _: LogicalRelation => LocalRelation(leaf.output)
          }
          .transformAllExpressions {
            case a: AttributeReference if ids.contains(a.exprId) => a.withExprId(ExprId(ids(a.exprId).toLong))
          }
          .canonicalized
      }
    val left  = normalized(actual.queryExecution.analyzed)
    val right = normalized(expected.queryExecution.analyzed)
    DataType.equalsIgnoreNullability(actual.schema, expected.schema) &&
    actual.schema.fieldNames.sameElements(expected.schema.fieldNames) && left.nonEmpty && left == right
  }

  /** Refuses when a name collected at `snapshots` no longer resolves to the same physical Delta table. */
  def verifyCollected(spark: SparkSession, snapshots: Map[String, Snapshot]): Unit = {
    val logs = DeltaTableVersion.deltaLogOptions(spark, snapshots.keys.toSeq)
    snapshots.foreach { case (name, end) =>
      val log = logs.get(name).getOrElse {
        throw new IllegalStateException(s"CDF input '$name' is no longer a Delta table")
      }
      val head = StatementSnapshots.latest(log)
      require(
        path(log.dataPath.toString) == path(end.deltaLog.dataPath.toString) &&
          head.metadata.id == end.metadata.id && head.version >= end.version,
        s"CDF input '$name' changed physical identity after collection"
      )
    }
  }

  /** Tracked sources that `captured` read from a different physical Delta table than the view recorded. */
  def changedIdentities(properties: Map[String, String], captured: Captured): Seq[String] = {
    val recorded = recordedIdentities(properties)
    captured.sources
      .filter { source =>
        source.tracked && recorded.get(source.name.toLowerCase(java.util.Locale.ROOT)).exists {
          case (dataPath, tableId) => path(dataPath) != path(source.dataPath) || tableId != source.tableId
        }
      }
      .map(_.name)
  }

  /** One source snapshot a refresh recorded. */
  final case class Recorded(name: String, dataPath: String, tableId: String, version: Long, tracked: Boolean)

  /** The sources of `analyzed` pinned to the snapshots a refresh recorded.
    *
    * Every Delta scan must match exactly one recorded snapshot of the same physical table, by name
    * for tracked sources and by path for untracked scans.
    */
  def recorded(
      spark: SparkSession,
      vector: Seq[Recorded],
      sourceNames: Seq[String],
      schemas: Map[String, StructType],
      analyzed: LogicalPlan
  ): Captured = {
    val current = capture(spark, sourceNames, schemas, Nil, analyzed)
    require(current.sources.size == vector.size, "The recorded source vector does not match the query's sources")
    val recordedSources = current.sources.map { source =>
      val matches = vector.filter { entry =>
        entry.tracked == source.tracked &&
        (if (source.tracked) entry.name == source.name else path(entry.dataPath) == path(source.dataPath))
      }
      require(matches.size == 1, s"No recorded snapshot of source '${source.name}'")
      val entry = matches.head
      require(
        path(entry.dataPath) == path(source.dataPath) && entry.tableId == source.tableId,
        s"Source '${source.name}' was replaced after its snapshot was recorded"
      )
      source.copy(version = entry.version)
    }
    new Captured(recordedSources, Map.empty)
  }
}
