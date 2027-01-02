package org.openivm.spark.commands

import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.UUID
import java.util.concurrent.TimeUnit

import org.apache.hadoop.fs.{FileUtil, Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, OptimisticTransaction, TransactionExecutionObserver}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  DeltaCommitClassifier,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  RefreshProfileCatalog,
  StagingCatalog,
  StagingDelta
}
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBConf, OpenIvmStateSync, StateSyncWriterLeaseSpec}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._
import scala.util.Try

/** Runs `stop` once a transaction on the table at `location` has committed. */
private[commands] final class AfterCommit(location: String, stop: () => Unit) extends TransactionExecutionObserver {
  private var started = false
  def startingTransaction(f: => OptimisticTransaction): OptimisticTransaction = {
    val txn = f
    started ||= txn.deltaLog.dataPath.toUri.getPath == new HadoopPath(location).toUri.getPath
    txn
  }
  def preparingCommit[T](f: => T): T              = f
  def beginDoCommit(): Unit                       = ()
  def transactionCommitted(): Unit                = if (started) stop()
  def transactionAborted(): Unit                  = ()
  def beginBackfill(): Unit                       = ()
  def beginPostCommit(): Unit                     = ()
  def createChild(): TransactionExecutionObserver = this
}

/** Stops a driver after a refresh committed its target but before it published, then checks a new driver. */
private[commands] object UnpublishedRefreshDriver {
  private val Hash = "0123456789abcdef0123456789abcdef"

  /** @param sync    whether the stopped driver's local state is lost and restored from its last publication
    * @param catalog catalog backend; the Delta catalog always syncs state, since its intercept witness requires it
    * @param seal    whether every refresh leaves its writes unmarked and seals them with a commit of its own
    * @param window  whether the upstream view is a window over the labels, whose refresh deletes its rows and
    *                inserts them again in a second write, rather than a join
    * @param lease   whether the recovering driver writes its state-sync root under a writer lease, as the stopped
    *                one always does
    * @param full      whether the stopped refresh is a REFRESH ... FULL, which recomputes the upstream view
    * @param aggregate whether the upstream view is a clustered aggregate of the labels, read by a filter on its
    *                  counts, rather than a join
    * @param limited   how the cost of repairing the upstream window view ends them: `search` once the search for its keys
    *                  took too long, `first` before it starts, or not at all
    * @param bulk      whether the upstream view is so large that its refresh locates the rows it replaces
    */
  final case class Case(
      prefix: String,
      mode: String,
      cut: String,
      policy: String,
      sync: Boolean,
      scenario: String,
      catalog: String = "rocksdb",
      seal: Boolean = false,
      window: Boolean = false,
      lease: Boolean = true,
      full: Boolean = false,
      aggregate: Boolean = false,
      limited: String = "",
      logInput: String = "",
      change: String = "append",
      bulk: Boolean = false
  ) {
    def args: Seq[String] =
      Seq[Any](
        prefix,
        mode,
        cut,
        policy,
        sync,
        scenario,
        catalog,
        seal,
        window,
        lease,
        full,
        aggregate,
        limited,
        logInput,
        change,
        bulk
      )
        .map(_.toString)
  }

  def main(args: Array[String]): Unit = {
    val root  = Paths.get(args(0))
    val phase = args(1)
    val c = Case(
      args(2),
      args(3),
      args(4),
      args(5),
      args(6).toBoolean,
      args(7),
      args(8),
      args(9).toBoolean,
      args(10).toBoolean,
      args(11).toBoolean,
      args(12).toBoolean,
      args(13).toBoolean,
      args.lift(14).getOrElse(""),
      args.lift(15).getOrElse(""),
      args.lift(16).getOrElse("append"),
      args.lift(17).exists(_.toBoolean)
    )
    val result = root.resolve(s"$phase.result")
    try {
      run(root, phase, c)
      Files.write(result, "ok".getBytes(UTF_8))
    } catch {
      case t: Throwable =>
        Files.write(result, s"${t.getClass.getName}: ${t.getMessage}".getBytes(UTF_8))
        throw t
    }
  }

  private def run(root: Path, phase: String, c: Case): Unit = {
    val state = root.resolve(if (c.sync && phase == "recover") "restored-state" else "state")
    val builder = SparkSession
      .builder()
      .master("local[1]")
      .appName(s"${c.prefix}-$phase")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "localhost")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.sql.shuffle.partitions", "1")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.catalogImplementation", "hive")
      .config("spark.hadoop.javax.jdo.option.ConnectionURL", s"jdbc:derby:;databaseName=$root/metastore;create=true")
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toString)
      .config(FeatureGate.EnabledKey, "true")
      .config("spark.openivm.changeFeed.mode", c.mode)
      .config(FeatureGate.CatalogBackendKey, c.catalog)
      .config(FeatureGate.StatePathKey, state.toString)
      .config(FeatureGate.GcEnabledKey, "false")
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
      .config(OpenIvmRocksDBConf.MultiProcessKey, "false")
      .config(FeatureGate.StateSyncWriterLeaseTtlKey, StateSyncWriterLeaseSpec.CrashTtl)
      .config(FeatureGate.StateSyncWriterLeaseEnabledKey, (phase == "crash" || c.lease).toString)
      .config(RefreshCommitEvidence.SealOnlyKey, c.seal.toString)
      .config(FeatureGate.ProfileRefreshKey, (c.limited.nonEmpty || c.bulk).toString)
      .config(FeatureGate.RepairLimitMinMsKey, if (c.limited.nonEmpty) "0" else Long.MaxValue.toString)
      // A window stopped between two writes needs the native delete and insert, which change feed mode otherwise
      // replaces with one overwrite.
      .config(FeatureGate.WindowSinglePassReplaceEnabledKey, (!(c.window && c.cut == "k0")).toString)
    val synced = c.sync || c.catalog == "delta"
    val spark =
      (if (synced) builder.config(FeatureGate.StateSyncUriKey, root.resolve("remote").toUri.toString) else builder)
        .getOrCreate()
    try {
      MvCatalog.ensureTables(spark)
      StagingCatalog.ensureTables(spark)
      val fixture = new Fixture(spark, c)
      if (phase == "crash") fixture.crash() else fixture.recover()
    } finally spark.stop()
  }

  private final case class State(
      parentHead: Long,
      parentLast: Long,
      parentCursor: String,
      childHead: Long,
      childLast: Long,
      childCursor: String,
      childPending: Int
  )

  private final class Fixture(spark: SparkSession, c: Case) {
    private val items  = s"${c.prefix}_items"
    private val labels = s"${c.prefix}_labels"
    private val parent = s"${c.prefix}_parent"
    private val child  = s"${c.prefix}_child"
    private def from(table: String): String =
      if (c.logInput == "path")
        s"delta.`${spark.sessionState.catalog.getTableMetadata(TableIdentifier(table)).location}`"
      else table
    private lazy val body =
      if (c.bulk && c.limited.isEmpty)
        // One group of more rows than a refresh compares by position, so it replaces the group by its key.
        "SELECT id, label, a, b, COUNT(*) OVER (PARTITION BY a, b) AS n FROM (SELECT id, label, " +
          s"CASE WHEN id < 0 THEN 1 ELSE 0 END AS a, CASE WHEN label = '' THEN 1 ELSE 0 END AS b FROM $labels) AS g"
      else if (c.window) s"SELECT id, label, ROW_NUMBER() OVER (ORDER BY id, label) AS pos FROM $labels"
      else if (c.aggregate)
        s"SELECT label AS g, COUNT(*) AS n, SUM(id) AS s, AVG(CAST(id AS DECIMAL(12,2))) AS m FROM ${from(labels)} " +
          "GROUP BY label"
      else if (c.limited == "first")
        s"SELECT id, label, n FROM (SELECT f.id, d.label, COUNT(*) OVER (PARTITION BY f.id) AS n, ROW_NUMBER() OVER (" +
          s"PARTITION BY f.id ORDER BY d.label) AS rn FROM $items f LEFT JOIN $labels d ON f.id = d.id) WHERE rn = 1"
      else if (c.limited == "search")
        "SELECT DISTINCT id, label, n, total FROM (SELECT id, label, COUNT(*) OVER (PARTITION BY id, label) AS n, " +
          "SUM(id) OVER (PARTITION BY id, label ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) " +
          s"AS total FROM (SELECT id, 'item' AS label FROM $items UNION ALL SELECT id, label FROM $labels) AS members)"
      else s"SELECT f.id, d.label FROM ${from(items)} f LEFT JOIN ${from(labels)} d ON f.id = d.id"
    private val columns =
      if (c.bulk && c.limited.isEmpty) "id, label, a, b, n"
      else if (c.window) "id, label, pos"
      else if (c.aggregate) "g, n, s, m"
      else if (c.limited == "search") "id, label, n, total"
      else if (c.limited == "first") "id, label, n"
      else "id, label"
    private val outcomes = ArrayBuffer.empty[String]

    // The child's definition over `from`: the parent, or the parent's query.
    private def reader(from: String): String =
      if (c.aggregate) s"SELECT g, n, s FROM $from WHERE n > 0" else s"SELECT id, label FROM $from"
    private val readerColumns = if (c.aggregate) "g, n, s" else "id, label"

    private def sql(text: String): Unit      = { spark.sql(text).collect(); () }
    private def meta(mv: String): MvMetadata = MvCatalog.lookup(spark, TableIdentifier(mv)).get
    private def head(mv: String): Long       = DeltaTableVersion.requireLatest(spark, meta(mv).location)
    private def history(mv: String, after: Long): Seq[(Long, String, String)] =
      spark
        .sql(s"DESCRIBE HISTORY delta.`${meta(mv).location}`")
        .collect()
        .map(r => (r.getAs[Long]("version"), r.getAs[String]("operation"), r.getAs[String]("userMetadata")))
        .filter(_._1 > after)
        .sortBy(_._1)
        .toSeq
    private def stages(mv: String): Seq[StagingDelta] = {
      val m = meta(mv)
      StagingCatalog.collectFor(spark, MvCommandHelper.metaName(m.name), m.sourceTables, m.sourceWatermarks)
    }
    private def pending(mv: String): Int = stages(mv).size
    private var orphans                  = Seq.empty[StagingDelta]
    private def cursor(mv: String): String = {
      val m    = meta(mv)
      val name = MvCommandHelper.metaName(m.name)
      (m.changeWatermarks.toSeq.map { case (source, mark) => s"$source=${mark.encode}" } ++
        m.sourceTables.map(source => s"$source@${CdfWatermarkCatalog.get(spark, name, source)}")).sorted.mkString(";")
    }
    private def state(): State =
      State(
        head(parent),
        meta(parent).lastVersion,
        cursor(parent),
        head(child),
        meta(child).lastVersion,
        cursor(child),
        pending(child)
      )

    private def refresh(mv: String): Either[String, String] =
      Try(spark.sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$Hash' IF EXISTS").head()).toEither match {
        case Right(row) =>
          val outcome = row.getAs[String]("outcome")
          outcomes += s"$mv:$outcome"
          Right(outcome)
        case Left(error) => Left(describe(error))
      }

    // REFRESH ... FULL returns no row, so it reports only that it ran.
    private def refreshFull(mv: String): Either[String, String] =
      Try(spark.sql(s"REFRESH MATERIALIZED VIEW $mv FULL").collect()).toEither match {
        case Right(_)    => Right("full")
        case Left(error) => Left(describe(error))
      }

    private def describe(error: Throwable): String =
      Iterator.iterate(error)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString(" <- ")

    private def eligibility(mv: String): String =
      spark.sql(s"SHOW OPENIVM REFRESH ELIGIBILITY $mv EXPECT QUERY HASH '$Hash'").head().getString(0)

    private def refused(outcome: Either[String, String], reason: String): Boolean =
      outcome.fold(_.contains(reason), _ => false)

    private def requireExact(at: String): Unit = {
      def bag(left: String, right: String): (Long, Long) = {
        val l = spark.sql(left)
        val r = spark.sql(right)
        (l.exceptAll(r).count(), r.exceptAll(l).count())
      }
      val parentRows = s"SELECT $columns FROM $parent"
      val childRows  = s"SELECT $readerColumns FROM $child"
      def differs(left: String, right: String, what: String): Unit = {
        val (missing, extra) = bag(left, right)
        require(missing == 0L && extra == 0L, s"$at: $what (missing $missing rows, extra $extra rows)")
      }
      differs(body, parentRows, s"$parent differs from its query")
      differs(reader(s"($body)"), childRows, s"$child differs from its query")
      differs(reader(parent), childRows, s"$child differs from $parent")
    }

    private def create(mv: String, query: String, ifNotExists: Boolean = false): Unit = {
      val policy = if (c.policy == "auto") "AUTO" else "INCREMENTAL STRICT"
      // The aggregate parent keeps a clustered layout, as #485's view does.
      val layout = if (c.aggregate && mv == parent) "CLUSTER BY (g) " else ""
      sql(
        s"CREATE MATERIALIZED VIEW ${if (ifNotExists) "IF NOT EXISTS " else ""}$mv " +
          s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$Hash') ${layout}REFRESH POLICY $policy " +
          s"AS $query"
      )
    }

    def crash(): Unit = {
      val cdf =
        if (c.mode == "cdf") s" TBLPROPERTIES ('delta.enableChangeDataFeed'='${c.logInput.isEmpty}')" else ""
      sql(s"CREATE TABLE $items (id INT) USING DELTA$cdf")
      sql(s"CREATE TABLE $labels (id INT, label STRING) USING DELTA$cdf")
      sql(s"INSERT INTO $items VALUES (1), (1), (2)")
      if (c.bulk) {
        if (c.limited.nonEmpty) sql(s"INSERT INTO $items SELECT id FROM range(10, 300000)")
        val (bits, end) = if (c.limited.nonEmpty) (512, 300000) else (256, 1100000)
        sql(s"INSERT INTO $labels SELECT id, sha2(CAST(id AS STRING), $bits) FROM range(10, $end)")
      }
      // A window that starts with rows deletes them before it inserts their new positions.
      if (c.window || c.aggregate) sql(s"INSERT INTO $labels VALUES (5, 'z')")
      if (c.logInput.nonEmpty) sql(s"INSERT INTO $labels VALUES (2, 'x'), (2, 'w'), (1, 'v')")
      create(parent, body)
      create(child, reader(parent))
      if (c.limited.nonEmpty)
        MvCatalog.upsert(
          spark,
          meta(parent).copy(properties =
            meta(parent).properties + (RecomputeDiff.LoadMsProperty -> "0") ++
              // A repair that was as fast as computing the view, so the refresh starts one.
              (if (c.limited == "search")
                 Seq(RepairLimit.RepairMsProperty, RepairLimit.ComputeMsProperty)
                   .map(_ -> RepairLimit.recorded(1, RepairLimit.cluster(spark)))
               else Nil)
          )
        )
      c.change match {
        case "append"    => sql(s"INSERT INTO $labels VALUES (1, 'a')")
        case "update"    => sql(s"UPDATE $labels SET label = 'y' WHERE label = 'x'")
        case "delete"    => sql(s"DELETE FROM $labels WHERE label = 'x'")
        case "overwrite" => sql(s"INSERT OVERWRITE TABLE $labels VALUES (1, 'reset'), (2, 'new')")
        case other       => throw new IllegalArgumentException(s"Unknown source change: $other")
      }
      if (c.sync) OpenIvmStateSync.backupNow(spark)
      def stop(): Unit                  = Runtime.getRuntime.halt(73)
      def run(): Either[String, String] = if (c.full) refreshFull(parent) else refresh(parent)
      val outcome = c.cut match {
        case "kc" => CommandConcurrencyInjection.withBeforeRefreshCapture(stop())(run())
        case "k0" => CommandConcurrencyInjection.withBeforeLaterTargetWrite(stop())(run())
        case "ks" =>
          TransactionExecutionObserver.withObserver(new AfterCommit(meta(parent).location, () => stop()))(run())
        case "k1" => CommandConcurrencyInjection.withBeforeRefreshFinalize(stop())(run())
        case _    => CommandConcurrencyInjection.withBeforeRefreshPublication(stop())(run())
      }
      sys.error(s"The ${c.cut} cut was not reached: $outcome")
    }

    def recover(): Unit = {
      val start = state()
      if (c.full) return recoverFull(start)
      require(start.parentHead > start.parentLast, s"The stopped refresh left no unpublished commit: $start")
      val orphan = c.mode == "intercept" && c.cut == "k2" && !c.sync
      require(start.childPending == (if (orphan) 1 else 0), s"Unexpected pending stages: $start")
      orphans = stages(child)
      val tags = history(parent, start.parentLast).flatMap(commit => Option(commit._3))
      require(
        orphans.forall(_.producerRefreshId.exists { id =>
          tags
            .flatMap(DeltaCommitClassifier.refreshEvidence)
            .exists(_.get("id").contains(DeltaCommitClassifier.refreshIdField(id)))
        }),
        s"A stage does not name the stopped refresh: $orphans; $tags"
      )
      c.scenario match {
        case "retry" =>
          recoverParent(start)
          consumeChild()
          quietAndNext(start)
        case "source-cut-restored" =>
          val source  = DeltaLog.forTable(spark, TableIdentifier(labels))
          val version = source.update().version
          val commit  = new HadoopPath(source.logPath, f"$version%020d.json")
          require(version > 0L, s"No source commit to roll back: $version")
          require(commit.getFileSystem(spark.sessionState.newHadoopConf()).delete(commit, false))
          DeltaLog.clearCache()
          require(DeltaTableVersion.requireLatest(spark, labels) == version - 1L)
          for (_ <- 1 to 2) {
            val retry = refresh(parent)
            require(
              refused(retry, "source cut") && refused(retry, labels) && refused(retry, s"version $version"),
              s"Missing source-cut recovery guidance: $retry"
            )
            require(!refused(retry, "skipped"), s"An ordinary source was described as skip-listed: $retry")
            require(state() == start, s"A refused recovery advanced state: ${state()} vs $start")
          }
        case "child-first" =>
          refuseChild(start)
          recoverParent(start)
          consumeChild()
          quietAndNext(start)
        case "legacy-child" =>
          val exposed = CommandConcurrencyInjection.withLegacyUpstreamReads(refresh(child))
          require(exposed.isRight && head(child) > start.childHead, s"The child did not read the commit: $exposed")
          recoverParent(start)
          consumeChild()
          quietAndNext(start)
        case "foreign" =>
          val target = meta(parent).location
          sql(s"INSERT INTO delta.`$target` SELECT * FROM delta.`$target` LIMIT 1")
          val written = state()
          for (_ <- 1 to 2) {
            val retry = refresh(parent)
            require(refused(retry, "refuses a full refresh"), s"Foreign target change accepted: $retry")
            require(state() == written, s"A refused parent refresh made progress: ${state()} vs $written")
            refuseChild(written)
          }
          require(!history(parent, start.parentLast).exists(_._2 == "RESTORE"), "A foreign change was rolled back")
        case "unattributed" | "restore-unattributed" =>
          // A stage recorded before producers were stored names none. Recording stamps a new key, so drop the
          // attributed record first.
          orphans.map(_.stagingPath).distinct.foreach(StagingCatalog.removeStagingPathEverywhere(spark, _))
          orphans.foreach(stage => StagingCatalog.record(spark, stage.copy(producerRefreshId = None)))
          require(stages(child).forall(_.producerRefreshId.isEmpty), "The stage still names its producer")
          if (c.scenario == "restore-unattributed")
            sql(s"RESTORE TABLE delta.`${meta(parent).location}` TO VERSION AS OF ${start.parentLast}")
          val expected = if (c.scenario == "unattributed") start else state()
          for (_ <- 1 to 2) {
            val retry = refresh(parent)
            require(refused(retry, "pending changes"), s"Unattributed stage was ignored: $retry")
            require(state() == expected, s"A refused parent refresh made progress: ${state()} vs $expected")
            refuseChild(expected)
          }
        case "policy" =>
          // The policy change publishes a new recorded state, which the stopped refresh's commits do not name.
          sql(s"ALTER MATERIALIZED VIEW $parent SET REFRESH POLICY INCREMENTAL")
          refreshOverStopped(start)
        case "strict-foreign" =>
          // Another writer's commit leaves STRICT nothing to restore, so it refuses and the view switches to AUTO.
          foreignCommit(parent)
          val written = state()
          val retry   = refresh(parent)
          require(refused(retry, "refuses a full refresh"), s"Foreign target change accepted: $retry")
          require(state() == written, s"A refused parent refresh made progress: ${state()} vs $written")
          sql(s"ALTER MATERIALIZED VIEW $parent SET REFRESH POLICY AUTO")
          refreshOverStopped(start)
        case "restore" =>
          // A RESTORE back to the recorded version is no lag, so the next refresh replays the stopped one's input.
          sql(s"RESTORE TABLE delta.`${meta(parent).location}` TO VERSION AS OF ${start.parentLast}")
          refreshOverStopped(start)
        case "witness" =>
          // The intercept witness recovers through a recompute that stages the interval from the recorded version.
          val retry = refresh(parent)
          require(
            retry == Right("full_refresh_executed"),
            s"Parent retry: $retry; ${history(parent, start.parentLast)}"
          )
          require(meta(parent).lastVersion == head(parent), "The parent retry did not publish its target")
          consumeChild()
          val live = StagingCatalog.referencedStagingPaths(spark)
          require(orphans.forall(stage => !live.contains(stage.stagingPath)), s"An orphan stage survived: $orphans")
          outcomes.clear()
          quietAndNext(start)
        case "consumed" | "policy-consumed" =>
          if (c.scenario == "policy-consumed") sql(s"ALTER MATERIALIZED VIEW $parent SET REFRESH POLICY INCREMENTAL")
          // A consumer that read the stage past the fence and stopped before pruning it.
          StagingCatalog.markConsumed(spark, MvCommandHelper.metaName(meta(child).name), orphans.map(_.stagingPath))
          val consumed = state()
          for (_ <- 1 to 2) {
            val retry = refresh(parent)
            require(refused(retry, "already consumed"), s"A consumed stage was withdrawn: $retry")
            require(state() == consumed, s"A refused parent refresh made progress: ${state()} vs $consumed")
            val live = StagingCatalog.referencedStagingPaths(spark)
            require(orphans.forall(stage => live.contains(stage.stagingPath)), "A consumed stage was withdrawn")
          }
          require(!history(parent, start.parentLast).exists(_._2 == "RESTORE"), "A consumed refresh was rolled back")
      }
    }

    // A driver stopped inside the parent's REFRESH ... FULL: before its recompute wrote, after the recompute committed,
    // or after it recorded its reader's changes. Each run restates a view, as dbt's CREATE IF NOT EXISTS does, then
    // refreshes it. Neither refresh refuses, ELIGIBILITY agrees, and the STRICT reader stays incremental and exact.
    private def recoverFull(start: State): Unit = {
      val committed = c.cut != "kc"
      require((start.parentHead > start.parentLast) == committed, s"Unexpected state after the ${c.cut} stop: $start")
      Seq(parent -> body, child -> reader(parent)).foreach { case (mv, query) =>
        create(mv, query, ifNotExists = true)
        val ready = eligibility(mv)
        val read  = refresh(mv)
        require(read.isRight, s"$mv after the stop, ELIGIBILITY $ready: $read; ${history(parent, start.parentLast)}")
        require(ready == "eligible", s"$mv refreshed ($read), but ELIGIBILITY reported $ready")
      }
      requireExact("after recovery")
      outcomes.clear()
      quietAndNext(start)
    }

    // Adds a copy of one target file directly through Delta, as another writer would.
    private def foreignCommit(mv: String): Unit = {
      val log  = DeltaLog.forTable(spark, meta(mv).location)
      val file = log.update().allFiles.head()
      val copy = s"foreign-${UUID.randomUUID()}.parquet"
      val conf = spark.sessionState.newHadoopConf()
      val fs   = log.dataPath.getFileSystem(conf)
      FileUtil.copy(fs, new HadoopPath(log.dataPath, file.path), fs, new HadoopPath(log.dataPath, copy), false, conf)
      log
        .startTransaction(None, None)
        .commit(Seq(file.copy(path = copy, dataChange = true)), DeltaOperations.ManualUpdate)
      ()
    }

    // The parent refreshes without restoring the stopped refresh's commits. Its consumer applies its changes once.
    private def refreshOverStopped(start: State): Unit = {
      val retry = refresh(parent)
      require(retry.isRight, s"Parent retry: $retry; ${history(parent, start.parentLast)}")
      require(meta(parent).lastVersion == head(parent), s"The parent retry did not publish its target: ${state()}")
      requireExactParent()
      val live     = StagingCatalog.referencedStagingPaths(spark)
      val survived = orphans.count(stage => live.contains(stage.stagingPath))
      val read     = refresh(child)
      require(read.isRight, s"Child after the parent retry: $read")
      val exact = Try(requireExact("after the parent retry"))
      require(
        exact.isSuccess && survived == 0,
        s"${exact.failed.map(_.getMessage).getOrElse("exact")}; stopped refresh stages still pending: $survived"
      )
      outcomes.clear()
      quietAndNext(start)
    }

    private def refuseChild(expected: State): Unit = {
      val read = refresh(child)
      // In CDF mode the acknowledgement check can refuse the same commit first.
      require(
        refused(read, "unpublished changes") || refused(read, "does not acknowledge"),
        s"The child read an unpublished commit: $read"
      )
      require(state() == expected, s"A refused child refresh made progress: ${state()} vs $expected")
    }

    private def recoverParent(start: State): Unit = {
      val retry   = refresh(parent)
      val commits = history(parent, start.parentLast)
      val target  = meta(parent).properties(MvMetadata.TargetDeltaTableIdKey)
      if ((c.mode == "cdf" || c.catalog == "rocksdb") && c.cut != "k0" && c.lease) {
        // The stopped refresh marked its final commit, so the retry publishes that commit instead of restoring the
        // recorded version: a reader never sees the view go back to rows older than the ones it read (#389).
        require(retry == Right("no_pending_deltas"), s"Parent retry: $retry; $commits")
        require(!commits.exists(_._2 == "RESTORE"), s"The stopped refresh was restored: $commits")
        require(head(parent) == start.parentHead, s"The retry wrote the parent: ${state()}")
        val evidence = commits.flatMap(commit => Option(commit._3).flatMap(DeltaCommitClassifier.refreshEvidence))
        if (c.logInput.nonEmpty)
          require(evidence.exists(RefreshCommitEvidence.intentOf(_).nonEmpty), s"No recorded refresh intent: $commits")
        else if (c.sync) {
          // The halted driver stamped its final commit with its writer lease's token. This driver took the root's
          // lease after that one expired, under a later token, so it may publish the commit (#366).
          val stamped = evidence
            .filter(_.contains(DeltaCommitClassifier.FinalCommitField))
            .flatMap(_.get(DeltaCommitClassifier.WriterTokenField))
          val own = OpenIvmStateSync.writerToken(spark)
          require(
            stamped.nonEmpty && own.exists(token => stamped.forall(_.toLong < token)),
            s"Writer tokens $stamped, held $own: $commits"
          )
        }
      } else {
        // A refresh stopped between two of its writes, recovered through the Delta catalog's intercept witness, or
        // stamped with a writer lease's token while this driver holds none, is restored to the recorded version and
        // replayed.
        require(retry == Right("incremental_executed"), s"Parent retry: $retry; $commits")
        require(commits.exists(_._2 == "RESTORE"), s"The unpublished commit was not restored: $commits")
      }
      require(
        commits.forall { commit =>
          Option(commit._3).flatMap(DeltaCommitClassifier.refreshEvidence).exists(_.get("mv").contains(target))
        },
        s"An own commit is not attributed: $commits"
      )
      require(meta(parent).lastVersion == head(parent), "The parent retry did not publish its target")
      // The stage the stopped refresh left is replaced by the change of the published rows, staged once.
      val live = StagingCatalog.referencedStagingPaths(spark)
      require(orphans.forall(stage => !live.contains(stage.stagingPath)), s"An orphan stage survived: $orphans")
      require(pending(child) == (if (c.mode == "intercept") 1 else 0), s"Child stages after retry: ${stages(child)}")
      requireExactParent()
    }

    private def requireExactParent(): Unit = {
      val l = spark.sql(body)
      val r = spark.sql(s"SELECT $columns FROM $parent")
      require(l.exceptAll(r).count() == 0L && r.exceptAll(l).count() == 0L, s"$parent differs after its retry")
    }

    private def consumeChild(): Unit = {
      val read = refresh(child)
      require(read.isRight, s"Child after recovery: $read")
      requireExact("after recovery")
    }

    private def quietAndNext(start: State): Unit = {
      val before = state()
      val quiet  = Seq(refresh(parent), refresh(child))
      require(quiet.forall(_.isRight), s"Quiet refresh: $quiet")
      val after = state()
      require(after.parentHead == before.parentHead && after.childHead == before.childHead, s"Quiet wrote: $after")
      sql(s"INSERT INTO $labels VALUES (2, 'b')")
      val next = Seq(refresh(parent), refresh(child))
      require(next.forall(_ == Right("incremental_executed")), s"Next refresh: $next")
      requireExact("after the next change")
      require(
        meta(parent).lastVersion == head(parent) && meta(child).lastVersion == head(child),
        s"Unpublished target after the next change: ${state()}"
      )
      require(!outcomes.exists(o => o.contains("full_refresh") || o.contains("repair")), s"Full refresh: $outcomes")
      require(head(parent) > start.parentHead, "The parent did not advance")
      if (c.bulk) {
        val steps = RefreshProfileCatalog.scanAll(spark).map(_.stepName)
        val write = if (c.limited.isEmpty) "window_slice_merge" else "recompute_diff_merge"
        require(Seq("located_mixed_write", write).forall(steps.contains), s"Not replaced: ${steps.distinct}")
      }
      if (c.limited.nonEmpty) {
        val decision = if (c.limited == "first") "compute_first" else "recompute"
        val steps    = RefreshProfileCatalog.scanAll(spark).map(s => s.stepName -> s.detail)
        val limits   = steps.collect { case ("window_repair_limit", detail) => detail }
        require(
          limits.nonEmpty && limits.forall(_.startsWith(s"decision=$decision;")),
          s"Repair limits: $limits of ${steps.map(_._1).distinct.filterNot(s => s.startsWith("create_") || s.startsWith("rocksdb"))}"
        )
      }
    }
  }
}

abstract class UnpublishedRefreshCrashBase extends AnyFunSpec with Matchers {
  protected def prefix: String

  private val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
  private val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
    .filter(arg => arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))

  protected def crashAndRecover(
      mode: String,
      cut: String,
      policy: String,
      sync: Boolean,
      scenario: String,
      catalog: String = "rocksdb",
      seal: Boolean = false,
      window: Boolean = false,
      lease: Boolean = true,
      full: Boolean = false,
      aggregate: Boolean = false,
      limited: String = "",
      logInput: String = "",
      change: String = "append",
      bulk: Boolean = false
  ): Unit = {
    val c = UnpublishedRefreshDriver
      .Case(
        prefix,
        mode,
        cut,
        policy,
        sync,
        scenario,
        catalog,
        seal,
        window,
        lease,
        full,
        aggregate,
        limited,
        logInput,
        change,
        bulk
      )
    val root = Paths.get("target").toAbsolutePath.resolve(s"$prefix-${UUID.randomUUID().toString.take(8)}")
    Files.createDirectories(root)
    for ((phase, exit) <- Seq("crash" -> 73, "recover" -> 0)) {
      // The halted driver's writer lease must expire before a fresh driver may write its state-sync root.
      if (phase == "recover") StateSyncWriterLeaseSpec.awaitExpiry(root.resolve("remote"))
      val log = root.resolve(s"$phase.log")
      val process = new ProcessBuilder(
        (Seq(java, "-Xmx2g") ++ modules ++ Seq(
          "-cp",
          System.getProperty("java.class.path"),
          "org.openivm.spark.commands.UnpublishedRefreshDriver",
          root.toString,
          phase
        ) ++ c.args): _*
      ).redirectErrorStream(true).redirectOutput(log.toFile).start()
      try {
        val finished = process.waitFor(600, TimeUnit.SECONDS)
        val actual   = if (finished) Some(process.exitValue()) else None
        val result   = Try(new String(Files.readAllBytes(root.resolve(s"$phase.result")), UTF_8)).getOrElse("none")
        withClue(s"$phase of $c; see $log; result $result: ") {
          finished shouldBe true
          actual.get shouldBe exit
        }
      } finally if (process.isAlive) process.destroyForcibly()
    }
  }
}

class UnpublishedRefreshCdfRecoverySpec extends UnpublishedRefreshCrashBase {
  protected val prefix = "urc"

  it("publishes a STRICT refresh that stopped after its final commit instead of restoring it") {
    crashAndRecover("cdf", "k1", "strict", sync = false, "retry")
  }

  it("publishes the same commit after a fresh driver restores the last published state") {
    crashAndRecover("cdf", "k1", "strict", sync = true, "retry")
  }

  it("restores that commit instead when the fresh driver holds no writer lease to compare with its token") {
    crashAndRecover("cdf", "k1", "strict", sync = true, "retry", lease = false)
  }

  it("publishes an AUTO view's stopped refresh instead of restoring or recomputing it") {
    crashAndRecover("cdf", "k1", "auto", sync = false, "retry")
  }

  it("publishes a STRICT refresh whose own empty commit sealed its writes") {
    crashAndRecover("cdf", "k1", "strict", sync = false, "retry", seal = true)
  }

  it("publishes an AUTO refresh stopped before publication once its writes were sealed") {
    crashAndRecover("cdf", "k2", "auto", sync = false, "retry", seal = true)
  }

  // Its first write was not its final one, so readers may have seen rows the refresh had not finished writing.
  it("restores a window refresh stopped between deleting its rows and inserting them again") {
    crashAndRecover("cdf", "k0", "auto", sync = false, "retry", window = true)
  }

  it("publishes a window refresh that stopped after replacing its rows in one commit") {
    crashAndRecover("cdf", "k1", "auto", sync = false, "retry", window = true)
  }

  it("publishes a window repair that passed its limit and stopped after its commit") {
    crashAndRecover("cdf", "k1", "strict", sync = false, "retry", limited = "search")
  }

  it("publishes a small view that was computed first and stopped after its commit") {
    crashAndRecover("cdf", "k1", "strict", sync = true, "retry", limited = "first")
  }

  it("publishes a large view whose changed rows were replaced by position, and doesn't replace them again") {
    Seq("", "first").foreach(limited =>
      crashAndRecover("cdf", "k1", "strict", sync = false, "retry", limited = limited, bulk = true)
    )
  }

  // That commit already names itself the refresh's final one.
  it("publishes a large view stopped between replacing its rows by position and sealing that commit") {
    crashAndRecover("cdf", "ks", "strict", sync = false, "retry", bulk = true)
  }
}

class UnpublishedRefreshLogJoinSpec extends UnpublishedRefreshCrashBase {
  protected val prefix = "urlj"

  it("names an unavailable source cut without claiming ordinary inputs skipped rows") {
    crashAndRecover("cdf", "k1", "strict", sync = true, "source-cut-restored", logInput = "table")
  }

  Seq("table", "path").foreach { input =>
    it(s"publishes a STRICT join append from a $input source without change feed after losing local state") {
      crashAndRecover("cdf", "k1", "strict", sync = true, "retry", logInput = input)
    }
  }

  Seq("update", "delete").foreach { change =>
    it(s"publishes a STRICT join $change from sources without change feed after losing local state") {
      crashAndRecover("cdf", "k1", "strict", sync = true, "retry", logInput = "path", change = change)
    }
  }
}

class UnpublishedRefreshLogGroupSpec extends UnpublishedRefreshCrashBase {
  protected val prefix = "urlg"

  Seq("append", "update", "delete", "overwrite").foreach { change =>
    it(s"publishes a STRICT grouped $change from a source without change feed after losing local state") {
      crashAndRecover(
        "cdf",
        "k1",
        "strict",
        sync = true,
        "retry",
        aggregate = true,
        logInput = "path",
        change = change
      )
    }
  }
}

class UnpublishedRefreshLogForeignSpec extends UnpublishedRefreshCrashBase {
  protected val prefix = "urlf"

  it("refuses a foreign write after a stopped non-CDF refresh without advancing rows or cursors") {
    crashAndRecover("cdf", "k1", "strict", sync = true, "foreign", logInput = "path")
  }
}

class UnpublishedRefreshCdfConsumerSpec extends UnpublishedRefreshCrashBase {
  protected val prefix = "urk"

  it("keeps a consumer off an unpublished upstream commit until the upstream recovers") {
    crashAndRecover("cdf", "k1", "strict", sync = false, "child-first")
  }

  it("converges a consumer that already read the unpublished commit") {
    crashAndRecover("cdf", "k1", "strict", sync = false, "legacy-child")
  }

  it("refuses without rollback when a foreign write follows the unpublished commit") {
    crashAndRecover("cdf", "k1", "strict", sync = false, "foreign")
  }
}

class UnpublishedRefreshDeltaCatalogSpec extends UnpublishedRefreshCrashBase {
  protected val prefix = "urd"

  it("publishes a STRICT target commit whose driver stopped before the Delta catalog recorded it") {
    crashAndRecover("cdf", "k1", "strict", sync = false, "retry", catalog = "delta")
  }

  it("keeps a consumer off that commit until the upstream recovers under the Delta catalog") {
    crashAndRecover("cdf", "k1", "strict", sync = false, "child-first", catalog = "delta")
  }

  it("refuses without rollback when a foreign write follows that commit under the Delta catalog") {
    crashAndRecover("cdf", "k1", "strict", sync = false, "foreign", catalog = "delta")
  }
}

class UnpublishedRefreshInterceptRecoverySpec extends UnpublishedRefreshCrashBase {
  protected val prefix = "uri"

  it("publishes an intercept refresh that stopped before staging its consumer's change") {
    crashAndRecover("intercept", "k1", "auto", sync = false, "retry")
  }

  it("publishes it after a fresh driver restore drops the unpublished downstream stage") {
    crashAndRecover("intercept", "k2", "auto", sync = true, "retry")
  }

  it("publishes a STRICT intercept refresh whose own empty commit sealed its writes") {
    crashAndRecover("intercept", "k1", "strict", sync = false, "retry", seal = true)
  }

  it("restores a STRICT window refresh stopped between deleting its rows and inserting them again") {
    crashAndRecover("intercept", "k0", "strict", sync = false, "retry", window = true)
  }
}

class UnpublishedRefreshOrphanStageSpec extends UnpublishedRefreshCrashBase {
  protected val prefix = "uro"

  it("publishes a STRICT producer's stopped refresh and replaces the stage it left for its consumer") {
    crashAndRecover("intercept", "k2", "strict", sync = false, "retry")
  }

  it("keeps a consumer off that stage until its STRICT producer recovers") {
    crashAndRecover("intercept", "k2", "strict", sync = false, "child-first")
  }

  it("publishes an AUTO producer's stopped refresh instead of recomputing over its stage") {
    crashAndRecover("intercept", "k2", "auto", sync = false, "retry")
  }

  it("keeps a consumer off the stage until its producer recovers") {
    crashAndRecover("intercept", "k2", "auto", sync = false, "child-first")
  }
}

class UnpublishedRefreshUnattributedStageSpec extends UnpublishedRefreshCrashBase {
  protected val prefix = "urq"

  it("refuses a producer and its consumer while a stage names no producer") {
    crashAndRecover("intercept", "k2", "auto", sync = false, "unattributed")
  }

  it("refuses without rollback once a consumer recorded reading the stage of a stopped refresh") {
    crashAndRecover("intercept", "k2", "auto", sync = false, "consumed")
  }
}

class UnpublishedRefreshWitnessSpec extends UnpublishedRefreshCrashBase {
  protected val prefix = "urw"

  // An AUTO view recomputes from the witnessed version; a STRICT view restores the proven unpublished commits.
  it("withdraws the stage of a stopped refresh before a witnessed recompute stages its interval") {
    crashAndRecover("intercept", "k2", "auto", sync = false, "witness", catalog = "delta")
  }

  it("recomputes a witnessed view once a fresh driver restores the last published state") {
    crashAndRecover("intercept", "k2", "auto", sync = true, "witness", catalog = "delta")
  }

  it("restores a STRICT witnessed producer whose driver stopped before its publication") {
    crashAndRecover("intercept", "k2", "strict", sync = false, "retry", catalog = "delta")
  }

  it("restores a STRICT witnessed producer once a fresh driver restores the last published state") {
    crashAndRecover("intercept", "k2", "strict", sync = true, "retry", catalog = "delta")
  }
}

class UnpublishedRefreshUnrecoveredStageSpec extends UnpublishedRefreshCrashBase {
  protected val prefix = "uru"

  it("withdraws a stopped refresh's stage before the refresh after a policy change recomputes its interval") {
    crashAndRecover("intercept", "k2", "auto", sync = false, "policy")
  }

  it("withdraws it when STRICT refused another writer's commit and the view switched to AUTO") {
    crashAndRecover("intercept", "k2", "strict", sync = false, "strict-foreign")
  }

  it("refuses, without changes, a refresh after a policy change once a consumer read the stopped refresh's stage") {
    crashAndRecover("intercept", "k2", "auto", sync = false, "policy-consumed")
  }
}

class UnpublishedRefreshRestoredTargetSpec extends UnpublishedRefreshCrashBase {
  protected val prefix = "urr"

  it("withdraws a stopped AUTO refresh's stage once a RESTORE returns its target to the recorded version") {
    crashAndRecover("intercept", "k2", "auto", sync = false, "restore")
  }

  it("withdraws a stopped STRICT refresh's stage once a RESTORE returns its target to the recorded version") {
    crashAndRecover("intercept", "k2", "strict", sync = false, "restore")
  }

  it("refuses, without changes, a refresh after a RESTORE while a pending stage names no refresh") {
    crashAndRecover("intercept", "k2", "auto", sync = false, "restore-unattributed")
  }
}

/** A driver that stops inside a STRICT view's REFRESH ... FULL, before its recompute writes, after the recompute
  * commits, or after it records its reader's changes, leaves the STRICT view that reads it refreshing incrementally
  * and exactly once both views are restated and refreshed, as dbt runs them (#485). The upstream view is a join, or
  * a clustered aggregate whose table keeps hidden columns.
  */
abstract class UnpublishedRefreshFullBase(mode: String, aggregate: Boolean = false)
    extends UnpublishedRefreshCrashBase {
  Seq(
    "kc" -> "before its recompute writes",
    "k1" -> "after its recompute commits",
    "k2" -> "after it records its reader's changes"
  ).foreach { case (cut, when) =>
    it(s"keeps a STRICT reader incremental after a driver stops a REFRESH ... FULL $when") {
      crashAndRecover(mode, cut, "strict", sync = true, "full", full = true, aggregate = aggregate)
    }
  }
}

class UnpublishedRefreshFullCdfSpec extends UnpublishedRefreshFullBase("cdf") {
  protected val prefix = "fkc"
}

class UnpublishedRefreshFullInterceptSpec extends UnpublishedRefreshFullBase("intercept") {
  protected val prefix = "fki"
}

class UnpublishedRefreshFullAggregateCdfSpec extends UnpublishedRefreshFullBase("cdf", aggregate = true) {
  protected val prefix = "fka"
}

class UnpublishedRefreshFullAggregateInterceptSpec extends UnpublishedRefreshFullBase("intercept", aggregate = true) {
  protected val prefix = "fkb"
}
