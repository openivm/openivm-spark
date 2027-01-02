package org.openivm.spark.commands

import org.openivm.spark.common.SparkRelease

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import scala.util.control.NonFatal
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{
  Add,
  Alias,
  Attribute,
  AttributeSet,
  CurrentRow,
  Expression,
  ExprId,
  Literal,
  RowFrame,
  SpecifiedWindowFrame,
  SubqueryExpression,
  UnboundedPreceding,
  WindowExpression,
  WindowSpecDefinition
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Count, Sum}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Filter,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Union,
  Window
}
import org.apache.spark.sql.functions.{array, col, explode, lit, raise_error, struct, sum, when}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{
  ByteType,
  DataType,
  DecimalType,
  IntegerType,
  LongType,
  ShortType,
  StringType,
  StructType
}
import org.openivm.spark.common.{
  CdfChangeBatch,
  DeltaTableVersion,
  InlineDeletionVectors,
  LakehouseRoots,
  LogInputs,
  MvCatalog,
  MvMetadata,
  MvProjectionSource,
  SourceColumns
}
import org.openivm.spark.commands.CdfCreateSnapshots.{Captured, Source}

/** Keep the additive inputs to a range sweep. The final window, grid, lookups
  * and output expressions (including the statement clock) stay in Spark.
  */
private[commands] object RangeAggregateState extends org.apache.spark.internal.Logging {
  private def accept[A](ok: Boolean)(result: => A): Option[A] = if (ok) Some(result) else None
  case class Key(position: Int, plusOne: Boolean = false)
  case class Input(source: Source, positive: Vector[Key], negative: Vector[Key]) {
    val keys: Vector[String] = positive.indices.map(i => s"k$i").toVector
    def edges: Boolean       = negative.nonEmpty

    // Each input image contributes its sign once to support, and its sign
    // times the arm weight to the value. A zero value is still a live group.
    def update(incoming: DataFrame, previous: Option[DataFrame]): DataFrame = {
      val weight =
        if (previous.isEmpty) lit(1)
        else {
          val op = col("_change_type")
          when(op.isin("insert", "update_postimage"), lit(1))
            .when(op.isin("delete", "update_preimage"), lit(-1))
            .otherwise(raise_error(lit("Unexpected CDF image")).cast(IntegerType))
        }
      def values(fields: Vector[Key]): Vector[Column] = fields.zip(keys).map { case (field, name) =>
        val input = col("`" + source.schema(field.position).name.replace("`", "``") + "`")
        (if (field.plusOne) input + lit(1) else input).as(name)
      }
      val rows = if (edges) {
        def point(fields: Vector[Key], sign: Int) =
          struct((values(fields) :+ lit(sign).as("direction")): _*)
        val pair = array(point(positive, 1), point(negative, -1))
        incoming
          .select(explode(pair).as("edge"), weight.as("n"))
          .select((keys.map(k => col(s"edge.$k")) ++ Seq(col("n"), (col("n") * col("edge.direction")).as("v"))): _*)
      } else incoming.select((values(positive) :+ weight.as("n")): _*)
      val metrics = if (edges) Vector("n", "v") else Vector("n")
      val base    = previous.fold(rows)(prior => rows.union(prior))
      val totals  = metrics.map(m => sum(col(m).cast(DecimalType(38, 0))).as(m))
      val merged  = base.groupBy(keys.map(col): _*).agg(totals.head, totals.tail: _*)
      val count   = col("n")
      val invalid = count.isNull || count < 0 || count > Long.MaxValue ||
        (if (edges) col("v").isNull || col("v") > count || col("v") < -count else lit(false))
      merged
        .where(when(invalid, raise_error(lit("Invalid range group state")).cast("boolean")).otherwise(count > 0L))
        .select((keys.map(col) ++ metrics.map(m => col(m).cast(LongType).as(m))): _*)
    }
    def changes(spark: SparkSession, batch: CdfChangeBatch, read: Option[Set[String]]): DataFrame = {
      val log = DeltaLog.forTable(spark, new Path(source.dataPath))
      CdfCreateSnapshots.verifyChanges(
        log,
        source.tableId,
        batch.startVersionExclusive,
        batch.endVersionInclusive,
        allowMaintenance = true,
        read = read,
        keepContract = true
      )
      // A log input is read from its Delta log (LogInputs).
      val raw =
        if (LogInputs.isLogInput(log))
          LogInputs.changes(spark, log, batch.startVersionExclusive, batch.endVersionInclusive)
        else
          InlineDeletionVectors.read(spark, log, batch.startVersionExclusive, batch.endVersionInclusive)(
            (first, last) =>
              strictReader(spark)
                .option("readChangeFeed", "true")
                .option("startingVersion", first)
                .option("endingVersion", last)
                .load(source.dataPath)
          )
      MvProjectionSource.project(
        raw,
        source.schema,
        Seq("_change_type"),
        MvProjectionSource.outputNames(spark, source.name)
      )
    }
  }

  private def direct(p: LogicalPlan): LogicalPlan = p match {
    case SubqueryAlias(_, child) => direct(child)
    case _                       => p
  }
  private def strip(e: Expression): Expression = e match { case a: Alias => a.child; case _ => e }
  private def groupType(t: DataType) = t match {
    case StringType | ByteType | ShortType | IntegerType | LongType => true
    case _                                                          => false
  }
  private def key(input: LogicalPlan, expression: Expression): Option[Key] = {
    def position(a: Attribute): Option[Key] = {
      val i = input.output.indexWhere(_.exprId == a.exprId)
      accept(i >= 0 && groupType(a.dataType) && input.output(i).dataType == a.dataType)(Key(i))
    }
    strip(expression) match {
      case a: Attribute => position(a)
      case add @ Add(a: Attribute, Literal(1, IntegerType), _)
          if a.dataType == IntegerType && add.evalMode == Add(a, Literal(1)).evalMode =>
        position(a).map(_.copy(plusOne = true))
      case _ => None
    }
  }

  private type Bound = java.util.IdentityHashMap[LogicalPlan, Source]
  private def grouped(a: Aggregate, bound: Bound): Option[Input] = {
    val attrs = a.groupingExpressions.collect { case x: Attribute if groupType(x.dataType) => x }
    if (
      attrs.isEmpty || attrs.size != a.groupingExpressions.size || AttributeSet(attrs).size != attrs.size ||
      a.aggregateExpressions.size != attrs.size + 1 || attrs.zip(a.aggregateExpressions).exists { case (x, y) =>
        !x.semanticEquals(strip(y))
      }
    ) return None
    val in = direct(a.child)
    strip(a.aggregateExpressions.last) match {
      case AggregateExpression(Count(Seq(Literal(1, IntegerType))), Complete, false, None, _) =>
        Option(bound.get(in)).flatMap { source =>
          val keys = attrs.flatMap(x => key(in, x)).toVector
          accept(keys.size == attrs.size)(Input(source, keys, Vector.empty))
        }
      case AggregateExpression(Sum(w: Attribute, _), Complete, false, None, _) if w.dataType == IntegerType =>
        if (
          in.output.size != attrs.size + 1 || in.outputSet.size != in.output.size ||
          (attrs :+ w).zip(in.output).exists { case (x, y) => x.exprId != y.exprId }
        ) return None
        def arm(p: LogicalPlan, sign: Int): Option[(Source, Vector[Key])] = direct(p) match {
          case Project(columns, source) if columns.size == in.output.size && strip(columns.last) == Literal(sign) =>
            val leaf = direct(source)
            val keys = columns.init.flatMap(e => key(leaf, e)).toVector
            Option(bound.get(leaf)).filter(_ => keys.size == attrs.size).map(_ -> keys)
          case _ => None
        }
        in match {
          case u: Union if !u.byName && !u.allowMissingCol && u.children.size == 2 =>
            for {
              add <- arm(u.children.head, 1)
              sub <- arm(u.children.last, -1)
              if add._1 == sub._1
            } yield Input(add._1, add._2, sub._2)
          case _ => None
        }
      case _ => None
    }
  }

  final class Plan(
      val original: LogicalPlan,
      val inputs: Vector[Input],
      replacements: java.util.IdentityHashMap[LogicalPlan, (Int, Vector[String])]
  ) {
    // Restrict only a single, totally ordered prefix sweep. Every output row must retain its
    // partition identity through row-local operators; no join or aggregate may mix partitions.
    private def outputKeys: Option[Vector[(String, String)]] = {
      if (inputs.size != 1 || !inputs.head.edges) return None
      var partition = Vector.empty[String]
      var windows   = 0
      def lineage(node: LogicalPlan): Option[Map[ExprId, String]] =
        if (replacements.containsKey(node)) {
          val (index, columns) = replacements.get(node)
          accept(index == 0 && node.isInstanceOf[Aggregate]) {
            node.output
              .zip(columns)
              .collect {
                case (a, name) if inputs.head.keys.contains(name) => a.exprId -> name
              }
              .toMap
          }
        } else
          node match {
            case SubqueryAlias(_, child) => lineage(child)
            case p: Project if p.projectList.forall(_.deterministic) =>
              lineage(p.child).map { child =>
                p.projectList.flatMap { e =>
                  strip(e) match {
                    case a: Attribute => child.get(a.exprId).map(e.exprId -> _)
                    case _            => None
                  }
                }.toMap
              }
            case f: Filter if f.condition.deterministic => lineage(f.child)
            case w: Window =>
              windows += 1
              lineage(w.child).flatMap { child =>
                def keys(expressions: Seq[Expression]): Vector[String] =
                  expressions.collect { case a: Attribute => child.get(a.exprId) }.flatten.toVector
                val parts = keys(w.partitionSpec)
                val order = keys(w.orderSpec.map(_.child))
                val prefix = w.windowExpressions.forall(e =>
                  strip(e) match {
                    case WindowExpression(
                          AggregateExpression(Sum(_: Attribute, _), Complete, false, None, _),
                          WindowSpecDefinition(_, _, SpecifiedWindowFrame(RowFrame, UnboundedPreceding, CurrentRow))
                        ) =>
                      e.deterministic
                    case _ => false
                  }
                )
                accept(
                  windows == 1 && prefix && parts.nonEmpty && parts.size == w.partitionSpec.size &&
                    order.size == w.orderSpec.size && (parts ++ order).toSet == inputs.head.keys.toSet
                ) {
                  partition = parts.distinct
                  child
                }
              }
            case _ => None
          }
      lineage(original).flatMap { columns =>
        val exposed = partition.flatMap { key =>
          original.output.find(a => columns.get(a.exprId).contains(key)).map(a => key -> a.name)
        }
        accept(windows == 1 && exposed.size == partition.size)(exposed)
      }
    }

    def outputDomain(
        spark: SparkSession,
        previous: Vector[DataFrame],
        states: Vector[DataFrame]
    ): Option[OutputDomain] =
      outputKeys.map { columns =>
        val before = previous.head
        val after  = states.head
        // Compare support as well as signed value: a live zero-sum edge can appear or disappear.
        val changed = after.exceptAll(before).union(before.exceptAll(after))
        val keys = changed
          .select(columns.zipWithIndex.map { case ((key, _), i) => col(key).as(s"__ivm_range_key_$i") }: _*)
          .distinct()
        val selected = restrict(after, keys, columns.map(_._1))
        new OutputDomain(keys, columns.map(_._2), finish(spark, Vector(selected)))
      }

    def finish(spark: SparkSession, states: Vector[DataFrame]): DataFrame = {
      val replaced = original.transformDown {
        case p if replacements.containsKey(p) =>
          val (i, columns) = replacements.get(p)
          val rows         = states(i).select(columns.map(col): _*).queryExecution.analyzed
          require(rows.output.size == p.output.size)
          val aligned = rows.output.zip(p.output).map { case (cur, want) =>
            require(cur.dataType == want.dataType)
            Alias(cur, want.name)(
              exprId = want.exprId,
              qualifier = want.qualifier,
              explicitMetadata = Some(want.metadata)
            )
          }

          Project(aligned, rows)
      }
      StreamingDatasetAccess.ofRows(spark, replaced)
    }
  }

  private def restrict(rows: DataFrame, keys: DataFrame, names: Vector[String]): DataFrame = {
    def quoted(name: String): String = "`" + name.replace("`", "``") + "`"
    val condition = names.zipWithIndex
      .map { case (name, i) => rows(quoted(name)).eqNullSafe(keys(s"__ivm_range_key_$i")) }
      .reduce(_ && _)
    rows.join(keys, condition, "left_semi")
  }

  final class OutputDomain private[RangeAggregateState] (
      val keys: DataFrame,
      val columns: Vector[String],
      val rows: DataFrame
  ) {
    def prior(rows: DataFrame): DataFrame = restrict(rows, keys, columns)
  }

  def analyze(spark: SparkSession, snapshots: Captured, query: LogicalPlan): Option[Plan] = {
    if (
      !query.exists(_.isInstanceOf[Window]) || !query.exists(_.isInstanceOf[Union]) ||
      !snapshots.sources.forall(_.tracked) || query.exists(_.expressions.exists(SubqueryExpression.hasSubquery))
    ) return None
    val bound  = new Bound
    val pinned = snapshots.bind(spark, InlineCTE()(query), (p, source) => { bound.put(p, source); () })
    val totals = pinned.collect { case a: Aggregate => grouped(a, bound).map(a -> _) }.flatten
    val inputs = totals.map(_._2).distinct.toVector
    if (!inputs.exists(_.edges) || inputs.map(_.source.name).distinct.size != inputs.size) return None
    val replacements = new java.util.IdentityHashMap[LogicalPlan, (Int, Vector[String])]
    totals.foreach { case (node, in) =>
      val names = in.keys :+ (if (in.edges) "v" else "n")
      replacements.put(node, inputs.indexOf(in) -> names)
    }
    // A DISTINCT projection of any subset of grouping columns can read
    // the live groups instead of the original source. Leave DISTINCT in place.
    pinned.foreach {
      case Distinct(p @ Project(cols, child)) if bound.containsKey(direct(child)) =>
        val src = direct(child)
        val i   = inputs.indexWhere(in => !in.edges && in.source == bound.get(src))
        if (i >= 0) {
          val in    = inputs(i)
          val names = cols.flatMap(c => key(src, c).flatMap(k => in.keys.lift(in.positive.indexOf(k))))
          if (names.size == cols.size) replacements.put(p, i -> names.toVector)
        }
      case _ => ()
    }
    def covered(p: LogicalPlan): Boolean = replacements.containsKey(p) ||
      (!Option(bound.get(p)).exists(s => inputs.exists(_.source == s)) && p.children.forall(covered))
    accept(covered(pinned))(new Plan(pinned, inputs, replacements))
  }

  val Property = "_ivm_range_aggregates_v1"

  private def hash(data: String): String = java.security.MessageDigest
    .getInstance("SHA-256")
    .digest(data.getBytes(java.nio.charset.StandardCharsets.UTF_8))
    .map(b => f"$b%02x")
    .mkString

  private def homePath(spark: SparkSession, location: String): String =
    s"${LakehouseRoots.workRoot(spark).stripSuffix("/")}/_ivm/range_aggregates/${hash(location)}"

  private def home(spark: SparkSession, location: String): org.apache.hadoop.fs.Path =
    new org.apache.hadoop.fs.Path(homePath(spark, location))

  private def root(spark: SparkSession, location: String, id: String): org.apache.hadoop.fs.Path = {
    require(java.util.UUID.fromString(id).toString == id)
    new org.apache.hadoop.fs.Path(s"${homePath(spark, location)}/$id")
  }

  // The generations of the view at `location` other than `keep`: the one its published state named, and those of
  // refreshes that stopped before their state named them. A driver restored from the published state reads the
  // generation it names, so they go only once a state that names `keep` is published (#526).
  private def stale(spark: SparkSession, location: String, keep: String): Seq[org.apache.hadoop.fs.Path] =
    try {
      val dir = home(spark, location)
      val fs  = dir.getFileSystem(spark.sessionState.newHadoopConf())
      if (!fs.exists(dir)) Nil
      else
        fs.listStatus(dir)
          .toSeq
          .map(_.getPath)
          .filter(p => p.getName != keep && scala.util.Try(java.util.UUID.fromString(p.getName)).isSuccess)
    } catch { case NonFatal(_) => Nil }

  /** Deletes the generations [[Prepared.committed]] listed. Call only after the state that names the committed one is
    * published.
    */
  def reclaim(spark: SparkSession, generations: Seq[org.apache.hadoop.fs.Path]): Unit =
    generations.foreach { path =>
      try {
        path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, true)
        DeltaLog.invalidateCache(spark, path)
      } catch { case NonFatal(_) => () }
    }

  private def strictReader(spark: SparkSession) =
    spark.read.format("delta").option("ignoreMissingFiles", "false").option("ignoreCorruptFiles", "false")

  // The target and the state are independent Delta commits. A generation
  // is usable only together with the source vector published by finalize.
  // Never recover groups by listing physical files or picking the latest path.
  private case class Generation(id: String, tableId: String, signature: String) {
    def encode: String = Seq(id, tableId, signature).mkString(":")
    def read(spark: SparkSession, location: String): DataFrame = {
      val path = root(spark, location, id)
      val df   = strictReader(spark).option("versionAsOf", 0L).load(path.toString)
      CdfCreateSnapshots.verifyRead(df, Property, path.toString, tableId, 0L)
      df
    }
  }

  private def decode(value: String): Option[Generation] = value.split(":", -1).toList match {
    case List(id, table, signature) if signature.matches("[a-f0-9]{64}") => Some(Generation(id, table, signature))
    case _                                                               => None
  }

  // The MV mutation lock serializes readers of this private generation.
  // A changed identity is no longer ours to delete.
  private def retire(spark: SparkSession, location: String, state: Generation): Unit =
    try {
      val path     = root(spark, location, state.id)
      val snapshot = DeltaLog.forTable(spark, path).update()
      if (snapshot.version == 0L && snapshot.metadata.id == state.tableId) {
        path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, true)
        DeltaLog.invalidateCache(spark, path)
      }
    } catch { case NonFatal(_) => () }

  def retireStored(spark: SparkSession, meta: MvMetadata): Unit =
    meta.properties.get(Property).flatMap(decode).foreach(retire(spark, meta.location, _))

  final class Prepared private[RangeAggregateState] (
      val rows: DataFrame,
      next: Generation,
      previous: Option[Generation],
      location: String,
      domain: () => Option[OutputDomain],
      val unchangedInputs: Boolean
  ) {
    lazy val outputDomain: Option[OutputDomain] = domain()
    def stamp: String                           = next.encode
    // A clock-only refresh borrows the published generation. Neither a
    // successful commit nor an abandoned write may retire it.
    private def borrowed = previous.exists(_.id == next.id)
    // The generations to delete once the state that names `next` is published (see `reclaim`).
    def committed(): Seq[org.apache.hadoop.fs.Path] = stale(rows.sparkSession, location, next.id)
    def discard(): Unit                             = if (!borrowed) retire(rows.sparkSession, location, next)

    def discardAfterFailedCreate(meta: MvMetadata): Unit = {
      // A sealed CTAS can survive a failed publication. If the log cannot
      // be read, leave the generation intact for recovery.
      val retained = scala.util.Try {
        val snapshot = DeltaLog.forTable(rows.sparkSession, new Path(location)).update()
        val props    = snapshot.metadata.configuration
        snapshot.version >= 0L && props.get(Property).contains(stamp) &&
        props.get(MvCommandHelper.CreateRecoveryWatermarksMarker).contains("true")
      }
      if (retained.toOption.contains(false)) discardIfUnpublished(meta)
    }

    def discardIfUnpublished(meta: MvMetadata): Unit = {
      // Publication may have succeeded before a later cleanup or telemetry failure.
      val published = scala.util.Try {
        MvCatalog.lookupStored(rows.sparkSession, meta.name).exists(_.properties.get(Property).contains(stamp))
      }
      if (published.toOption.contains(false)) discard()
    }
  }

  def verifyRecovered(
      spark: SparkSession,
      location: String,
      query: LogicalPlan,
      snapshots: Captured,
      stamp: String
  ): Unit = {
    // With no input changes, prepare only reads the previous generation. It re-signs a generation stamped
    // before #297, so compare the generation itself.
    def generation(value: String) = decode(value).map(g => (g.id, g.tableId))
    require(
      prepare(spark, location, query, snapshots, Some(stamp), Nil).exists(p =>
        generation(p.stamp) == generation(stamp)
      ),
      "Cannot recover a range aggregate with unverified group state"
    )
  }

  def candidate(query: LogicalPlan): Boolean =
    query.exists(_.isInstanceOf[Window]) && query.exists(_.isInstanceOf[Union])

  def attempt(
      spark: SparkSession,
      location: String,
      query: LogicalPlan,
      snapshots: Captured,
      previous: Option[String],
      batches: Seq[CdfChangeBatch],
      aged: AgedCdf.Feeds = Map.empty
  ): Option[Prepared] =
    try prepare(spark, location, query, snapshots, previous, batches, aged = aged)
    catch {
      case NonFatal(e) =>
        logDebug("Cannot prove a live additive range state, retaining the existing writer", e)
        None
    }

  // A committed clocked program must surface read failures. Only speculative
  // rewrites may use attempt to decline the optimization on an exception.
  def prepare(
      spark: SparkSession,
      location: String,
      query: LogicalPlan,
      snapshots: Captured,
      previous: Option[String],
      batches: Seq[CdfChangeBatch],
      verifiedRead: Option[CdfChangeBatch => DataFrame] = None,
      aged: AgedCdf.Feeds = Map.empty
  ): Option[Prepared] = {
    val conf = spark.sessionState.conf
    if (conf.ignoreMissingFiles || conf.ignoreCorruptFiles) return None
    val plan     = analyze(spark, snapshots, query).getOrElse(return None)
    val bySource = batches.map(b => b.baseTable -> b).toMap
    if (
      bySource.size != batches.size || batches.exists(b =>
        !b.hasBaseline ||
          !snapshots.versions.get(b.baseTable).contains(b.endVersionInclusive)
      )
    ) return None
    def settings(version: String) = Seq(
      version,
      conf.ansiEnabled.toString,
      conf.caseSensitiveAnalysis.toString,
      conf.sessionLocalTimeZone,
      spark.conf.get("spark.sql.storeAssignmentPolicy")
    ).map(hash).mkString
    // A group depends only on the columns the query reads, by name and physical identity, and not on comments (#297).
    // A read column dropped and added again under its name keeps its structure but not its values.
    lazy val read = SourceReadColumns.of(query)
    def identity(s: Source, read: Map[String, Set[String]]): String =
      SourceColumns
        .readOnly(
          SourceColumns.withIdentityOnly(
            DeltaLog.forTable(spark, new Path(s.dataPath)).getSnapshotAt(s.version).metadata.schema
          ),
          read.get(s.name)
        )
        .json
    def keyNames(input: Input, keys: Vector[Key]): String =
      keys.map(k => s"${input.source.schema(k.position).name}${if (k.plusOne) "+1" else ""}").mkString("[", ",", "]")
    def sign(versions: Seq[String], groups: Seq[String], version: String): String =
      hash(settings(version) + versions.mkString + groups.mkString)
    def signed(read: Map[String, Set[String]], before: Boolean, version: String): String = {
      val versions = snapshots.sources.sortBy(_.name).map { s =>
        val version = if (before) bySource.get(s.name).map(_.startVersionExclusive).getOrElse(s.version) else s.version
        Seq(
          s.name,
          s.dataPath,
          s.tableId,
          SourceColumns.withoutComments(SourceColumns.readOnly(s.schema, read.get(s.name))).json,
          identity(s, read),
          version.toString,
          MvProjectionSource.outputNames(spark, s.name).toString
        ).map(hash).mkString
      }
      val groups = plan.inputs.map { in =>
        Seq(in.source.name, keyNames(in, in.positive), keyNames(in, in.negative)).map(hash).mkString
      }
      sign(versions, groups, version)
    }
    def digest(before: Boolean): String = signed(read, before, SparkRelease.of(spark, query))
    // An engine before #319 signed every column a `SELECT *` in a CTE or a subquery brings in.
    def referenced(version: String): String = signed(SourceReadColumns.referenced(query), true, version)
    // The signature a generation stamped before #297: every column, with comments, and key positions, as the
    // sources were when it was stamped.
    def legacy(version: String): Option[String] = scala.util.Try {
      def at(s: Source): StructType = bySource.get(s.name).fold(s.schema) { b =>
        DeltaTableVersion.schemaAt(spark, DeltaLog.forTable(spark, new Path(s.dataPath)), b.startVersionExclusive)
      }
      val versions = snapshots.sources.sortBy(_.name).map { s =>
        val version = bySource.get(s.name).map(_.startVersionExclusive).getOrElse(s.version)
        Seq(
          s.name,
          s.dataPath,
          s.tableId,
          at(s).json,
          version.toString,
          MvProjectionSource.outputNames(spark, s.name).toString
        ).map(hash).mkString
      }
      val groups = plan.inputs.map { in =>
        val stamped = at(in.source)
        def positions(keys: Vector[Key]) =
          keys.map(k => k.copy(position = stamped.fieldIndex(in.source.schema(k.position).name)))
        Seq(in.source.name, positions(in.positive).toString, positions(in.negative).toString).map(hash).mkString
      }
      sign(versions, groups, version)
    }.toOption
    val old = previous.map(v =>
      decode(v)
        .filter(g =>
          Seq(SparkRelease.of(spark, query), spark.version).distinct.exists(version =>
            g.signature == signed(read, true, version) ||
              g.signature == referenced(version) || legacy(version).contains(g.signature)
          )
        )
        .getOrElse(return None)
    )
    val prior = old.map(_.read(spark, location))
    def extract(data: DataFrame, i: Int): DataFrame =
      data.where(col(s"g$i").isNotNull).select(s"g$i.*")
    def finish(data: DataFrame, next: Generation): Prepared = {
      val states = plan.inputs.indices.map(i => extract(data, i)).toVector
      new Prepared(
        plan.finish(spark, states),
        next,
        old,
        location,
        () =>
          prior.flatMap(p => plan.outputDomain(spark, plan.inputs.indices.map(i => extract(p, i)).toVector, states)),
        prior.nonEmpty && batches.isEmpty
      )
    }
    // The verified groups remain valid if only a lookup changed or the
    // statement clock advanced. Evaluate the final projection at this tick.
    if (old.nonEmpty && !plan.inputs.exists(input => bySource.contains(input.source.name)))
      return Some(finish(prior.get, old.get.copy(signature = digest(false))))

    val grouped = plan.inputs.zipWithIndex.map { case (input, position) =>
      val s = input.source
      val totals = prior match {
        case None =>
          val start = strictReader(spark).option("versionAsOf", s.version).load(s.dataPath)
          CdfCreateSnapshots.verifyRead(start, s.name, s.dataPath, s.tableId, s.version)
          input.update(
            MvProjectionSource.project(start, s.schema, names = MvProjectionSource.outputNames(spark, s.name)),
            None
          )
        case Some(df) =>
          val previousRows = extract(df, position)
          bySource.get(s.name).fold(previousRows) { batch =>
            val changes = verifiedRead.fold(
              aged.get(batch).fold(input.changes(spark, batch, read.get(s.name)))(_.rows(byteExact = false))
            )(verified => verified(batch))
            input.update(changes, Some(previousRows))
          }
      }
      totals.select(struct(totals.columns.map(col).toIndexedSeq: _*).as(s"g$position"))
    }
    // A single commit contains all inputs. Separate nullable structs preserve
    // dissimilar key types, signed totals, and an empty input's schema.
    val id   = java.util.UUID.randomUUID().toString
    val path = root(spark, location, id)
    grouped.reduce(_.unionByName(_, allowMissingColumns = true)).write.format("delta").save(path.toString)
    val snapshot = DeltaLog.forTable(spark, path).update()
    require(snapshot.version == 0L)
    val next = Generation(id, snapshot.metadata.id, digest(false))
    try {
      Some(finish(next.read(spark, location), next))
    } catch {
      case NonFatal(e) => retire(spark, location, next); throw e
    }
  }
}
