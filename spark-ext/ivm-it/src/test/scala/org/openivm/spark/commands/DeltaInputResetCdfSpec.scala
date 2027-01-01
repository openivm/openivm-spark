package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.{FileStatus, LocalFileSystem, Path}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{Action, AddFile, Metadata}
import org.openivm.spark.common.{
  CdfChangePropagation,
  CdfWatermarkCatalog,
  DeltaSourceChanges,
  DeltaSourcePolicy,
  FeatureGate,
  MvCatalog,
  OpenIvmInputRebaselineRequiredException
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, StandardOpenOption}
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

object ResetReviewDisk {
  @volatile var watched = ""
  val calls             = new AtomicInteger()
}

class ResetReviewDisk extends LocalFileSystem {
  override def getFileStatus(path: Path): FileStatus = {
    if (path.getName == ResetReviewDisk.watched) ResetReviewDisk.calls.incrementAndGet()
    super.getFileStatus(path)
  }
}

/** With the replacement difference off (see [[DeltaInputReplacementDiffCdfSpec]] for the default), a whole-table
  * replacement of a relation-local input resets it, as an overwrite or TRUNCATE does, and its downstream
  * views stay incremental: REPLACE TABLE and CREATE OR REPLACE TABLE [AS SELECT], with new metadata and table ID as OSS
  * Delta writes them or without metadata as Fabric's Delta does, and a Data Factory copy that commits `ReplaceTable`
  * with a new table ID and no rows, then `Update` with the rows, without commit timestamps. Rewrites with deletion
  * vectors stay changes, and a `dataChange=false` rewrite under any operation name stays maintenance. A replacement
  * that drops or retypes a column the view reads stops the refresh with an error that names it.
  */
class DeltaInputResetCdfSpec extends IvmParitySpecBase("delta-input-reset") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.hadoop.fs.file.impl"               -> classOf[ResetReviewDisk].getName,
    "spark.hadoop.fs.file.impl.disable.cache" -> "true",
    FeatureGate.ProfileRefreshKey             -> "true",
    FeatureGate.StateSyncAsyncEnabledKey      -> "false",
    FeatureGate.ReplacementDiffEnabledKey     -> "false"
  )

  private val hash        = "6b0f3c2a9d8e47f1a5c4b3d2e1f0a9b8"
  private val exact       = "WITH ('changeFeedMode'='log', 'skipChangeCommits'='false')"
  private val skip        = "WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')"
  private val Reset       = "correctness_repair_executed" -> "whole_source_overwrite"
  private val Incremental = "incremental_executed"
  private val json        = new ObjectMapper()

  private def create(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()

  private def guarded(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def refresh(view: String): (String, String) = {
    val row = guarded(view)
    row.getString(5) -> row.getString(6)
  }

  /** The evidence a guarded refresh recorded for the one input of `view`. */
  private def input(view: String, row: Row): JsonNode =
    json.readTree(RefreshEvidence.evidence(spark, view, row.getString(4))).get("sources").get(0)

  private def location(table: String): String =
    spark.sessionState.catalog.getTableMetadata(TableIdentifier(table)).location.toString

  private def log(table: String): DeltaLog = DeltaLog.forTable(spark, location(table))

  private def tableId(table: String): String = log(table).update().metadata.id

  private def cursors(view: String) = MvCatalog.lookup(spark, TableIdentifier(view)).get.changeWatermarks

  private def causes(error: Throwable): Iterator[Throwable] =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null)

  private def messages(error: Throwable): String = causes(error).map(e => String.valueOf(e.getMessage)).mkString(" | ")

  /** Writes `actions` as the next commit of `table`, as a writer outside Spark does: without a commit timestamp. */
  private def commit(table: String, actions: Seq[String]): Long = {
    val version = log(table).update().version + 1L
    val file    = new File(new File(new URI(location(table))), f"_delta_log/$version%020d.json")
    Files.write(
      file.toPath,
      actions.mkString("", "\n", "\n").getBytes(StandardCharsets.UTF_8),
      StandardOpenOption.CREATE_NEW
    )
    log(table).update().version shouldBe version
    version
  }

  private def info(operation: String): String =
    s"""{"commitInfo":{"operation":"$operation","operationParameters":{},"engineInfo":"DataFactoryCopy_3.0.2.600"}}"""

  /** Data Factory's `ReplaceTable`: metadata with a new table ID, and every file removed without adding a row. */
  private def replaceTable(table: String): Long = {
    val snapshot = log(table).update()
    val now      = System.currentTimeMillis()
    val metadata = snapshot.metadata.copy(id = UUID.randomUUID().toString, createdTime = Some(now))
    commit(
      table,
      Seq(info("ReplaceTable"), metadata.json) ++ snapshot.allFiles.collect().map(_.removeWithTimestamp(now).json)
    )
  }

  /** A commit of `operation` that adds files with the rows of `values`, as Data Factory's `Update` loads them. With
    * `replace` it also removes every file but writes no metadata, as Fabric's `CREATE OR REPLACE TABLE AS SELECT` does.
    */
  private def load(table: String, values: String, operation: String = "Update", replace: Boolean = false): Long = {
    val now = System.currentTimeMillis()
    val removes =
      if (replace) log(table).update().allFiles.collect().toSeq.map(_.removeWithTimestamp(now).json) else Nil
    val adds =
      if (values.isEmpty) Nil
      else {
        val stage = s"${table}_stage"
        spark.sql(s"DROP TABLE IF EXISTS $stage")
        spark.sql(s"CREATE TABLE $stage USING DELTA AS SELECT * FROM VALUES $values AS t(k, v)")
        val (from, to) = (new File(new URI(location(stage))), new File(new URI(location(table))))
        log(stage).update().allFiles.collect().toSeq.map { add =>
          val name = s"copy-${UUID.randomUUID()}.parquet"
          Files.copy(new File(from, add.path).toPath, new File(to, name).toPath)
          add.copy(path = name, dataChange = true).json
        }
      }
    commit(table, (info(operation) +: removes) ++ adds)
  }

  /** A `dataChange=false` rewrite of every file by `operation`, as Fabric's V-Order rewrite commits one. */
  private def rewrite(table: String, operation: String): Long = {
    val (dir, now) = (new File(new URI(location(table))), System.currentTimeMillis())
    val files = log(table).update().allFiles.collect().toSeq.flatMap { add =>
      val name = s"rewrite-${UUID.randomUUID()}.parquet"
      Files.copy(new File(dir, add.path).toPath, new File(dir, name).toPath)
      Seq(add.removeWithTimestamp(now, dataChange = false).json, add.copy(path = name, dataChange = false).json)
    }
    commit(table, info(operation) +: files)
  }

  // The actions of the latest commit of `table`.
  private def latest(table: String): Seq[Action] = {
    val delta = log(table)
    delta.getChanges(delta.update().version, failOnDataLoss = true).next()._2
  }

  /** Whether the latest commit of `table` added a file with a deletion vector. */
  private def deletionVectors(table: String): Boolean =
    latest(table).exists {
      case add: AddFile => add.deletionVector != null
      case _            => false
    }

  /** A source of `(k INT, v INT)` rows without a change data feed, as the Data Factory copy writes it. */
  private def source(table: String, rows: String, properties: String = ""): Unit = {
    spark.sql(s"CREATE TABLE $table (k INT, v INT) USING DELTA $properties")
    spark.sql(s"INSERT INTO $table VALUES $rows")
    ()
  }

  it("reviews resets without probing an ordinary append and still checks a reset before approval") {
    val (src, mv) = ("dir_review", "dir_review_mv")
    source(src, "(1, 10)")
    create(mv, s"SELECT k, v FROM $src $skip")
    val meta = MvCatalog.lookup(spark, TableIdentifier(mv)).get
    def review(): Unit = {
      val profile = RefreshProfile.start(spark, mv, RefreshProfile.Mode.Refresh)
      try DeltaInputRefresh.beforeRestore(spark, meta, profile, None, resume = false).get.checked.plans.size shouldBe 1
      finally RefreshProfile.clearActive(profile)
    }
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.SkipOnResetKey -> "fail")) {
      sql(s"INSERT INTO $src VALUES (2, 20)")
      val delta  = log(src)
      val append = delta.getChanges(2L, failOnDataLoss = true).next()._2.collectFirst { case f: AddFile => f }.get
      ResetReviewDisk.watched = new Path(append.path).getName
      ResetReviewDisk.calls.set(0)
      try {
        review()
        ResetReviewDisk.calls.get() shouldBe 0
        sql(s"INSERT OVERWRITE $src VALUES (3, 30)")
        val reset = delta.update().allFiles.head()
        val file  = new Path(delta.dataPath, reset.path)
        ResetReviewDisk.watched = file.getName
        file.getFileSystem(delta.newDeltaHadoopConf()).delete(file, false) shouldBe true
        ResetReviewDisk.calls.set(0)
        intercept[java.io.FileNotFoundException](review()).getMessage should include(file.getName)
        ResetReviewDisk.calls.get() shouldBe 1
      } finally ResetReviewDisk.watched = ""
    }
  }

  it("resets an implicit exact input at each Data Factory ReplaceTable that mints a table ID, then reads its Update") {
    val (src, mv, child) = ("dir_copy", "dir_copy_mv", "dir_copy_child")
    source(src, "(1, 10), (2, 20), (2, 21)")
    create(mv, s"SELECT k, v FROM $src")
    DeltaInputs.recordedPolicies(MvCatalog.lookup(spark, TableIdentifier(mv)).get).values.toSeq shouldBe
      Seq(DeltaSourcePolicy("log", skip = false))
    val totals = s"SELECT k, SUM(v) AS total, COUNT(*) AS n FROM %s GROUP BY k"
    create(child, totals.format(mv))
    def children(): Unit = {
      refresh(child)._1 shouldBe Incremental
      assertMvCorrect(child, totals.format(src))
    }

    val created  = tableId(src)
    val replaced = replaceTable(src)
    tableId(src) should not be created
    val reset = guarded(mv)
    (reset.getString(5), reset.getString(6)) shouldBe Reset
    val evidence = input(mv, reset)
    evidence.get("table_id").asText() shouldBe tableId(src)
    evidence.get("baseline_version").asLong() shouldBe replaced
    evidence.get("overwrites").get(0).get("operation").asText() shouldBe "REPLACETABLE"
    assertMvCorrect(mv, s"SELECT k, v FROM $src")
    children()

    load(src, "(3, 30), (2, 22)")
    refresh(mv)._1 shouldBe Incremental
    assertMvCorrect(mv, s"SELECT k, v FROM $src")
    children()

    // The next day's copy, both commits read by one refresh.
    replaceTable(src)
    load(src, "(5, 50), (5, 51)")
    refresh(mv) shouldBe Reset
    assertMvCorrect(mv, s"SELECT k, v FROM $src")
    children()
    refresh(mv)._1 shouldBe "no_pending_deltas"
  }

  it("resets an exact input at every table replacement, with or without new metadata and table ID") {
    val (src, mv, child) = ("dir_sql", "dir_sql_mv", "dir_sql_child")
    source(src, "(1, 10), (2, 20), (2, 21)")
    val query = s"SELECT k, SUM(v) AS total, COUNT(*) AS n FROM %s GROUP BY k"
    create(mv, query.format(s"$src $exact"))
    create(child, s"SELECT n, COUNT(*) AS keys FROM $mv GROUP BY n")
    def run(statement: String): () => Unit = () => { spark.sql(statement).collect(); () }
    // Fabric's Delta 3.2 commits a replacement with no metadata: the table ID and schema stay, every file is replaced.
    def fabric(operation: String, values: String): () => Unit = () => {
      load(src, values, operation, replace = true); ()
    }
    // Each step: what it writes, whether it resets the input, and whether it writes new metadata with a new table ID.
    Seq[(String, () => Unit, Boolean, Boolean)](
      (
        "CREATE OR REPLACE TABLE AS SELECT",
        run(s"CREATE OR REPLACE TABLE $src USING DELTA AS SELECT * FROM VALUES (2, 5), (3, 30), (3, 31) AS t(k, v)"),
        true,
        true
      ),
      ("INSERT", run(s"INSERT INTO $src VALUES (4, 40), (2, 6)"), false, false),
      (
        "Fabric CREATE OR REPLACE TABLE AS SELECT",
        fabric("CREATE OR REPLACE TABLE AS SELECT", "(1, 1), (4, 4)"),
        true,
        false
      ),
      ("Fabric REPLACE TABLE AS SELECT", fabric("REPLACE TABLE AS SELECT", "(4, 44), (4, 45)"), true, false),
      ("REPLACE TABLE", run(s"REPLACE TABLE $src (k INT, v INT) USING DELTA"), true, true),
      ("INSERT", run(s"INSERT INTO $src VALUES (5, 50)"), false, false),
      ("Fabric CREATE OR REPLACE TABLE", fabric("CREATE OR REPLACE TABLE", ""), true, false),
      ("INSERT", run(s"INSERT INTO $src VALUES (6, 60)"), false, false)
    ).foreach { case (label, write, reset, renewed) =>
      withClue(label) {
        val before = tableId(src)
        write()
        // OSS Delta 3.2 and 4.2 write new metadata with a new table ID for a SQL replacement.
        latest(src).exists(_.isInstanceOf[Metadata]) shouldBe renewed
        (tableId(src) != before) shouldBe renewed
        val (outcome, reason) = refresh(mv)
        if (reset) (outcome, reason) shouldBe Reset else outcome shouldBe Incremental
        assertMvCorrect(mv, query.format(src))
        if (label == "CREATE OR REPLACE TABLE AS SELECT") {
          // The keys changed but the child still reads one group of size 1 and one of size 2.
          val version = mvDataVersion(child)
          refresh(child) shouldBe (("runtime_empty_delta_skip", null))
          mvDataVersion(child) shouldBe version
          val parent = MvCatalog.lookup(spark, TableIdentifier(child)).get.sourceTables.head
          CdfWatermarkCatalog.get(spark, child, parent) shouldBe Some(mvDataVersion(mv))
        } else refresh(child)._1 shouldBe Incremental
        assertMvCorrect(child, s"SELECT n, COUNT(*) AS keys FROM (${query.format(src)}) GROUP BY n")
      }
    }
  }

  it("keeps an exact log input exact across UPDATE, MERGE, DELETE, INSERT OVERWRITE and TRUNCATE") {
    val (src, mv, child) = ("dir_dml", "dir_dml_mv", "dir_dml_child")
    source(src, "(1, 10), (2, 20), (3, 30)")
    create(mv, s"SELECT k, v FROM $src $exact")
    create(child, s"SELECT k, SUM(v) AS total FROM $mv GROUP BY k")
    def run(statement: String): () => Unit = () => { spark.sql(statement).collect(); () }
    // Delta 3.2 and 4.2 reject TRUNCATE TABLE. Engines that accept it remove every file in one TRUNCATE commit.
    def truncate(): Unit = {
      val now = System.currentTimeMillis()
      commit(src, info("TRUNCATE") +: log(src).update().allFiles.collect().toSeq.map(_.removeWithTimestamp(now).json))
      ()
    }
    val unchanged = ("noop_fast_exit", "maintenance_only") -> "no_pending_deltas"
    Seq[(String, () => Unit, ((String, String), String))](
      ("UPDATE", run(s"UPDATE $src SET v = v + 1 WHERE k = 1"), (Incremental -> null) -> Incremental),
      (
        "MERGE",
        run(
          s"MERGE INTO $src t USING (SELECT * FROM VALUES (2, 200), (6, 60) AS s(k, v)) s ON t.k = s.k " +
            "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT *"
        ),
        (Incremental -> null) -> Incremental
      ),
      ("DELETE", run(s"DELETE FROM $src WHERE k = 3"), (Incremental                           -> null) -> Incremental),
      ("INSERT OVERWRITE", run(s"INSERT OVERWRITE TABLE $src VALUES (7, 70), (8, 80)"), Reset -> Incremental),
      // Fabric rewrites files after an overwrite under its own operation name, keeping every row.
      ("V-Order rewrite", () => { rewrite(src, "OPTIMIZE_VORDER_FAST_REWRITE"); () }, unchanged),
      ("TRUNCATE", () => truncate(), Reset                             -> Incremental),
      ("INSERT", run(s"INSERT INTO $src VALUES (9, 90)"), (Incremental -> null) -> Incremental)
    ).foreach { case (label, write, ((outcome, reason), downstream)) =>
      withClue(label) {
        write()
        val (refreshed, why) = refresh(mv)
        refreshed shouldBe outcome
        if (reason != null) why shouldBe reason
        assertMvCorrect(mv, s"SELECT k, v FROM $src")
        refresh(child)._1 shouldBe downstream
        assertMvCorrect(child, s"SELECT k, SUM(v) AS total FROM $src GROUP BY k")
      }
    }
  }

  it("keeps a deletion-vector input exact across UPDATE, DELETE and MERGE, and resets it at a replacement") {
    val (src, mv, child) = ("dir_dv", "dir_dv_mv", "dir_dv_child")
    val vectors          = "TBLPROPERTIES ('delta.enableDeletionVectors'='true')"
    source(src, "(1, 10), (2, 20), (3, 30), (4, 40)", vectors)
    create(mv, s"SELECT k, v FROM $src")
    create(child, s"SELECT k, SUM(v) AS total FROM $mv GROUP BY k")
    def check(outcome: (String, String)): Unit = {
      val (refreshed, reason) = refresh(mv)
      refreshed shouldBe outcome._1
      if (outcome._2 != null) reason shouldBe outcome._2
      assertMvCorrect(mv, s"SELECT k, v FROM $src")
      refresh(child)._1 shouldBe Incremental
      assertMvCorrect(child, s"SELECT k, SUM(v) AS total FROM $src GROUP BY k")
    }
    // Each rewrites a file that keeps other rows by adding it back with a deletion vector: a change, never a reset.
    def dml(statements: String*): Unit = statements.foreach { statement =>
      withClue(statement) {
        spark.sql(statement).collect()
        deletionVectors(src) shouldBe true
        check(Incremental -> null)
      }
    }
    def merge(target: String, key: Int): String =
      s"MERGE INTO $target t USING (SELECT * FROM VALUES ($key, 200), (6, 60) AS s(k, v)) s ON t.k = s.k " +
        "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT *"
    dml(s"UPDATE $src SET v = v + 1 WHERE k = 1", s"DELETE FROM $src WHERE k = 3", merge(src, 2))

    spark.sql(
      s"CREATE OR REPLACE TABLE $src USING DELTA $vectors AS SELECT * FROM VALUES (2, 5), (7, 70), (8, 80) AS t(k, v)"
    )
    check(Reset)
    dml(s"DELETE FROM $src WHERE k = 7", s"UPDATE $src SET v = v + 1 WHERE k = 8")
    replaceTable(src)
    load(src, "(9, 90), (10, 100), (11, 110)")
    check(Reset)
    dml(s"DELETE FROM $src WHERE k = 9", merge(src, 10))
  }

  it("restarts a skipping input at a replacement and keeps the appends after it") {
    val (src, mv) = ("dir_skip", "dir_skip_mv")
    source(src, "(1, 10), (2, 20)")
    create(mv, s"SELECT k, v FROM $src $skip")
    spark.sql(s"DELETE FROM $src WHERE k = 1")
    refresh(mv) shouldBe ("noop_fast_exit" -> "skip_change_commits")
    assertMvCorrect(mv, "SELECT * FROM VALUES (1, 10), (2, 20) AS t(k, v)")

    spark.sql(s"CREATE OR REPLACE TABLE $src USING DELTA AS SELECT * FROM VALUES (3, 30), (4, 40) AS t(k, v)")
    val replaced = log(src).update().version
    spark.sql(s"DELETE FROM $src WHERE k = 3")
    spark.sql(s"INSERT INTO $src VALUES (5, 50)")
    val reset = guarded(mv)
    (reset.getString(5), reset.getString(6)) shouldBe Reset
    input(mv, reset).get("baseline_version").asLong() shouldBe replaced
    assertMvCorrect(mv, "SELECT * FROM VALUES (3, 30), (4, 40), (5, 50) AS t(k, v)")

    replaceTable(src)
    load(src, "(6, 60)")
    refresh(mv) shouldBe Reset
    assertMvCorrect(mv, "SELECT * FROM VALUES (6, 60) AS t(k, v)")
    load(src, "(7, 70)")
    refresh(mv)._1 shouldBe Incremental
    assertMvCorrect(mv, "SELECT * FROM VALUES (6, 60), (7, 70) AS t(k, v)")
  }

  it("reads a commit it cannot classify as its files' rows on an exact input, and restarts a skipping one there") {
    val src = "dir_unknown"
    source(src, "(1, 10), (2, 20)")
    create(s"${src}_exact", s"SELECT k, v FROM $src $exact")
    create(s"${src}_skip", s"SELECT k, v FROM $src $skip")
    spark.sql(s"DELETE FROM $src WHERE k = 1")
    load(src, "(3, 30)", operation = "Copy")
    refresh(s"${src}_exact")._1 shouldBe Incremental
    refresh(s"${src}_skip") shouldBe Reset
    Seq("exact", "skip").foreach(kind => assertMvCorrect(s"${src}_$kind", s"SELECT k, v FROM $src"))
  }

  it("refuses a replacement that retypes or drops a column the view reads and leaves the view as it was") {
    Seq(
      (
        "dir_retyped",
        "SELECT k, CAST(v AS BIGINT) AS v FROM VALUES (1, 10) AS t(k, v)",
        "`v` changed from INT to BIGINT"
      ),
      ("dir_dropped", "SELECT k FROM VALUES (1) AS t(k)", "dropped `v`")
    ).foreach { case (src, replacement, change) =>
      withClue(src) {
        val mv = s"${src}_mv"
        source(src, "(1, 10), (2, 20)")
        create(mv, s"SELECT k, v FROM $src $exact")
        val (version, before) = (mvDataVersion(mv), cursors(mv))
        spark.sql(s"CREATE OR REPLACE TABLE $src USING DELTA AS $replacement")
        val error    = intercept[Exception](sql(s"REFRESH MATERIALIZED VIEW $mv").collect())
        val replaced = causes(error).collectFirst { case r: DeltaSourceChanges.IncompatibleReplacement => r }
        withClue(messages(error)) {
          replaced.map(_.getMessage).getOrElse("") should
            (include(mv) and include(change) and include(s"DROP MATERIALIZED VIEW"))
        }
        mvDataVersion(mv) shouldBe version
        cursors(mv) shouldBe before
        assertMvCorrect(mv, "SELECT * FROM VALUES (1, 10), (2, 20) AS t(k, v)")
      }
    }
  }

  it("resets a cdf input at a replacement that turns its change feed off, then refuses the changes after it") {
    val (src, mv) = ("dir_feed", "dir_feed_mv")
    spark.sql(s"CREATE TABLE $src (k INT, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    spark.sql(s"INSERT INTO $src VALUES (1, 10), (2, 20)")
    create(mv, s"SELECT k, v FROM $src WITH ('changeFeedMode'='cdf', 'skipChangeCommits'='false')")
    spark.sql(
      s"CREATE OR REPLACE TABLE $src USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='false') " +
        "AS SELECT * FROM VALUES (3, 30) AS t(k, v)"
    )
    CdfChangePropagation.logHasCdf(log(src)) shouldBe false
    refresh(mv) shouldBe Reset
    assertMvCorrect(mv, s"SELECT k, v FROM $src")

    spark.sql(s"INSERT INTO $src VALUES (4, 40)")
    val (version, before) = (mvDataVersion(mv), cursors(mv))
    val error             = intercept[IllegalStateException](refresh(mv))
    error.getMessage should (include(src) and include(mv) and include("'delta.enableChangeDataFeed' = 'true'"))
    mvDataVersion(mv) shouldBe version
    cursors(mv) shouldBe before
    assertMvCorrect(mv, "SELECT * FROM VALUES (3, 30) AS t(k, v)")
  }

  it("requires explicit intent for an untagged full-file partition overwrite and retains its append tail") {
    val (src, mv) = ("dir_unscoped", "dir_unscoped_mv")
    source(src, "(1, 10), (2, 20)", "PARTITIONED BY (k)")
    create(mv, s"SELECT k, v FROM $src $skip")
    val sourceLog = log(src)
    val old       = sourceLog.update().allFiles.collect().toSeq.map(_.remove.json)
    val replacement =
      sourceLog.startTransaction(None, None).writeFiles(spark.sql("SELECT * FROM VALUES (1, 11), (2, 22) AS t(k,v)"))
    val write =
      """{"commitInfo":{"operation":"WRITE","operationParameters":{"mode":"Overwrite","partitionBy":"[\"k\"]"}}}"""
    val reset = commit(src, (write +: old) ++ replacement.map(_.json))
    spark.sql(s"INSERT INTO $src VALUES (3, 33)")
    val before = cursors(mv) -> mvDataVersion(mv)
    intercept[IllegalArgumentException](guarded(mv)).getMessage should include("Ambiguous partitioned Delta overwrite")
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.SkipOnResetKey -> "fail")) {
      val error = intercept[DeltaSourceChanges.DestructiveReset](guarded(mv))
      error.ambiguousVersions shouldBe Seq(reset)
      error.deletedRows shouldBe 2L
      (cursors(mv) -> mvDataVersion(mv)) shouldBe before
      assertMvCorrect(mv, "SELECT * FROM VALUES (1, 10), (2, 20) AS t(k,v)")
      MvCommandHelper.withSessionConf(spark, Map(FeatureGate.SkipAcceptResetKey -> error.acceptance)) {
        val audit = input(mv, guarded(mv)).get("accepted_reset")
        audit.get("ambiguous_overwrites").get(0).asLong() shouldBe reset
      }
      spark.sql(s"INSERT INTO $src VALUES (4, 44)")
      refresh(mv)._1 shouldBe Incremental
      assertMvCorrect(mv, s"SELECT k, v FROM $src")
    }
  }

  it("skips an emptying retention delete but cannot authorize a recreated skipping input") {
    val (src, mv) = ("dir_guard_recreated", "dir_guard_recreated_mv")
    source(src, "(1, 10)")
    create(mv, s"SELECT k, v FROM $src $skip")
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.SkipOnResetKey -> "fail")) {
      spark.sql(s"DELETE FROM $src WHERE k <= 10")
      refresh(mv) shouldBe ("noop_fast_exit" -> "skip_change_commits")
      val before = cursors(mv) -> mvDataVersion(mv)
      val old    = tableId(src)
      spark.sql(s"DROP TABLE $src")
      spark.sql(s"CREATE TABLE $src USING DELTA AS SELECT 2 AS k, 20 AS v")
      val current = tableId(src)
      def refused(version: Long): Unit = {
        val error = intercept[Exception](guarded(mv))
        if (version == 0L) {
          val rebaseline = causes(error)
            .collectFirst { case e: OpenIvmInputRebaselineRequiredException => e }
            .getOrElse(throw error)
          rebaseline.condition shouldBe "OPENIVM_INPUT_REBASELINE_REQUIRED"
          rebaseline.getSqlState shouldBe "55000"
          rebaseline.view shouldBe mv
          rebaseline.getMessage should (include(s"source_history_changed: Delta input default.$src") and include(
            "RESUME INPUTS FROM CURRENT SNAPSHOT cannot recover rewritten history"
          ))
        } else {
          val recreated =
            causes(error).collectFirst { case e: DeltaSourceChanges.RecreatedTable => e }.getOrElse(throw error)
          recreated.recorded shouldBe old
          recreated.found shouldBe current
          recreated.version shouldBe version
          recreated.subscription shouldBe Some(mv -> s"default.$src")
        }
        (cursors(mv) -> mvDataVersion(mv)) shouldBe before
        assertMvCorrect(mv, "SELECT 1 AS k, 10 AS v")
      }
      refused(0L)
      spark.sql(s"INSERT INTO $src VALUES (3, 30)")
      spark.sql(s"INSERT INTO $src VALUES (4, 40)")
      refused(2L)
    }
  }

  it("refuses an input dropped and created again, naming the table ID it last read") {
    val (src, mv) = ("dir_recreated", "dir_recreated_mv")
    source(src, "(1, 10)")
    create(mv, s"SELECT k, v FROM $src $exact")
    val (created, version) = (tableId(src), mvDataVersion(mv))
    spark.sql(s"DROP TABLE $src")
    source(src, "(2, 20)")
    val error     = intercept[Exception](sql(s"REFRESH MATERIALIZED VIEW $mv").collect())
    val recreated = causes(error).collectFirst { case r: DeltaSourceChanges.RecreatedTable => r }
    withClue(messages(error)) {
      recreated.map(_.getMessage).getOrElse("") should
        (include(mv) and include(created) and include("DROP MATERIALIZED VIEW"))
    }
    mvDataVersion(mv) shouldBe version
    assertMvCorrect(mv, "SELECT 1 AS k, 10 AS v")
  }
}
