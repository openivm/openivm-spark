package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.concurrent.atomic.AtomicLong

/** The latest version of each account in an append-only history, where the view outputs only a normalized spelling of
  * the account. The view keeps the account as a hidden column, so a later version replaces the stored one without a read
  * of the history.
  */
class WindowHiddenPartitionKeyCdfSpec extends IvmParitySpecBase("window-hidden-partition-key") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    // Without row counts in the log, the stored rows are replaced by a MERGE.
    "spark.databricks.delta.stats.collect" -> "true"
  )

  private val hash     = "0123456789abcdef0123456789abcdef"
  private val history  = "whp_history"
  private val view     = "whp_current"
  private val hidden   = "openivm_partition_key_0"
  private val accounts = 400L
  private val versions = 50L
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  private val query =
    s"""WITH latest_version AS (
       |  SELECT account, plan, name, started,
       |    ROW_NUMBER() OVER (PARTITION BY account ORDER BY started DESC, row_id DESC, plan DESC, name DESC) AS rn
       |  FROM $history WHERE is_current = TRUE AND region = 'r00'
       |)
       |SELECT LOWER(TRIM(account)) AS account, TRIM(plan) AS plan, name, started
       |FROM latest_version WHERE rn = 1""".stripMargin

  // One consumer copies the view's columns. The other ranks its rows, and keeps its own key hidden.
  private val children = Seq(
    "whp_copy" -> s"SELECT * FROM $view",
    "whp_latest" ->
      s"""SELECT UPPER(account) AS account, plan, started FROM (
         |  SELECT *, ROW_NUMBER() OVER (PARTITION BY account ORDER BY started DESC, plan DESC, name DESC) AS rn
         |  FROM $view) WHERE rn = 1""".stripMargin
  )

  private def at(version: Any) = s"timestamp_seconds(1700000000 + $version)"

  /** A version of `account`, a SQL literal, that starts `version` seconds in. */
  private def append(rows: (Long, String, Long, String)*): Unit =
    sql(
      s"INSERT INTO $history VALUES " + rows
        .map { case (id, account, version, plan) =>
          s"($id, $account, ${at(version)}, true, 'r00', '$plan', 'name $id', 'x')"
        }
        .mkString(", ")
    )

  private final class Refreshed(val steps: Map[String, String], val read: Long, val changes: Long) {
    override def toString: String = s"read=$read changes=$changes steps=$steps"
  }

  /** Refreshes the view and its consumers, and checks them and the view's change feed against the history. */
  private def refresh(): Refreshed = {
    val before = mvDataVersion(view)
    val read   = new AtomicLong()
    val tasks = new SparkListener {
      override def onTaskEnd(end: SparkListenerTaskEnd): Unit =
        Option(end.taskMetrics).foreach(m => read.addAndGet(m.inputMetrics.recordsRead))
    }
    val sc = spark.sparkContext
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(tasks)
    val receipt =
      try {
        val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
        OpenIvmCostCountBus.drain(sc)
        row
      } finally sc.removeSparkListener(tasks)
    receipt.getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(view, query)

    val after    = mvDataVersion(view)
    val path     = mvDataLocation(view)
    val previous = spark.read.format("delta").option("versionAsOf", before).load(path)
    val current  = spark.read.format("delta").load(path)
    def images(kinds: String) =
      if (after == before) current.limit(0)
      else
        spark.read
          .format("delta")
          .option("readChangeFeed", "true")
          .option("startingVersion", before + 1)
          .load(path)
          .where(s"_change_type IN ($kinds)")
          .selectExpr(current.columns.toSeq: _*)
    val added   = images("'insert','update_postimage'")
    val removed = images("'delete','update_preimage'")
    withClue("the change feed leads from the previous rows to the current ones: ") {
      previous.union(added).exceptAll(current.union(removed)).count() shouldBe 0L
      current.union(removed).exceptAll(previous.union(added)).count() shouldBe 0L
    }
    children.foreach { case (child, definition) =>
      refreshMv(child)
      assertMvCorrect(child, definition)
      spark.table(child).columns should not contain hidden
    }
    val steps = profiled(receipt.getAs[String]("refresh_id"))
    new Refreshed(steps, read.get(), added.count() + removed.count())
  }

  private def profiled(refreshId: String): Map[String, String] =
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(s => s.refreshId == refreshId && s.stepName.startsWith("window_"))
      .map(s => s.stepName -> s.detail)
      .toMap

  private def plans(account: String): Set[String] =
    spark.table(view).where(s"account = '$account'").select("plan").collect().map(_.getString(0)).toSet

  it("ranks appended versions against the stored rows, and reads the history for ties, updates and deletes") {
    sql(
      s"""CREATE TABLE $history (row_id BIGINT, account STRING, started TIMESTAMP, is_current BOOLEAN, region STRING,
         |  plan STRING, name STRING, unread STRING) USING DELTA""".stripMargin
    )
    sql(
      s"""INSERT INTO $history
         |SELECT a.id * 100 + v.id, concat('Acct', a.id), ${at("v.id")}, true, 'r00', concat(' plan-', v.id % 3, ' '),
         |  concat('name ', a.id), 'x'
         |FROM range($accounts) a CROSS JOIN range($versions) v""".stripMargin
    )
    // Two accounts with one normalized spelling.
    append((90001L, "'Twin'", 5L, "twin-a"), (90002L, "' tWIN '", 6L, "twin-b"))
    sql(s"EXPLAIN CREATE MATERIALIZED VIEW whp_probe REFRESH POLICY INCREMENTAL STRICT AS $query")
      .collect()
      .mkString should (include("can be incrementally refreshed") and not include hidden)
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $query")
    children.foreach { case (child, definition) => sql(s"CREATE MATERIALIZED VIEW $child $strict AS $definition") }
    val stored = accounts * versions

    // Each account of the pair is replaced on its own. An earlier version changes nothing.
    append(
      (90003L, "'Twin'", 20L, "twin-c"),
      (90004L, "'Acct1'", versions + 1L, "plan-new"),
      (90005L, "'acct2'", 1L, "plan-other"),
      (90006L, "'Acct3'", -5L, "plan-old"),
      (90007L, "'New'", 1L, "plan-new")
    )
    val later = refresh()
    info(s"history=$stored $later")
    withClue(s"$later: ") {
      later.read should be < stored / 10
      later.steps should contain key "window_gained_first_rows_stage"
      later.steps should not contain key("window_selected_rows_stage")
      // Two replaced rows and two new ones.
      later.changes shouldBe 6L
    }
    plans("twin") shouldBe Set("twin-b", "twin-c")
    plans("acct2") should have size 2
    plans("acct3") should not contain "plan-old"

    spark.table(view).columns.toSeq shouldBe Seq("account", "plan", "name", "started")
    spark.read.format("delta").load(mvDataLocation(view)).columns should contain(hidden)
    Seq(s"DESCRIBE TABLE $view", s"SHOW COLUMNS IN $view", s"SELECT * FROM $view LIMIT 1").foreach { statement =>
      withClue(s"$statement: ") { sql(statement).collect().mkString should not include hidden }
    }

    sql(s"VERIFY MATERIALIZED VIEW $view").head().getAs[String]("status") shouldBe "PASS"

    // The hidden column decides between versions that start together: the refresh reads the history.
    append((90008L, "'Acct4'", versions - 1L, "plan-tied"), (2L, "'Acct5'", versions - 1L, "plan-lost"))
    val tied = refresh()
    withClue(s"$tied: ") { tied.steps should contain key "window_selected_rows_stage" }
    plans("acct4") shouldBe Set("plan-tied")
    plans("acct5") should not contain "plan-lost"

    // Two later versions of one account that tie with each other.
    append((90009L, "'Acct6'", 70L, "plan-first"), (90010L, "'Acct6'", 70L, "plan-second"))
    refresh()
    plans("acct6") shouldBe Set("plan-second")

    // The NULL account is one partition, apart from the empty one.
    append((90011L, "NULL", 1L, "plan-null"), (90012L, "''", 1L, "plan-empty"))
    refresh().read should be < stored / 10
    append((90013L, "NULL", 2L, "plan-null-2"))
    val nullKey = refresh()
    withClue(s"$nullKey: ") {
      nullKey.read should be < stored / 10
      nullKey.changes shouldBe 2L
    }
    plans("") shouldBe Set("plan-empty")

    // A version the view already shows, and one the view filters out.
    append((90014L, "'Acct7'", 0L, "plan-early"))
    sql(s"INSERT INTO $history VALUES (90015, 'Acct7', ${at(99)}, false, 'r00', 'x', 'x', 'x')")
    val unchanged = refresh()
    withClue(s"$unchanged: ") {
      unchanged.changes shouldBe 0L
      unchanged.read should be < stored / 10
    }

    sql(s"UPDATE $history SET plan = 'plan-updated' WHERE account = 'Acct9' AND started = ${at(versions - 1L)}")
    sql(s"UPDATE $history SET is_current = false WHERE account = 'Acct10' AND started = ${at(versions - 1L)}")
    val updated = refresh()
    withClue(s"$updated: ") {
      updated.steps should contain key "window_selected_rows_stage"
      updated.changes shouldBe 4L
    }
    // One account of the pair leaves, and the other stays.
    sql(s"DELETE FROM $history WHERE account = 'Twin'")
    sql(s"DELETE FROM $history WHERE account = 'Acct11' AND started = ${at(versions - 1L)}")
    refresh()
    plans("twin") shouldBe Set("twin-b")
    append((90016L, "'Acct12'", 80L, "plan-mixed"))
    sql(s"DELETE FROM $history WHERE row_id = 90004")
    refresh()

    // Rows appended after them are ranked against the rows those refreshes stored.
    append((90017L, "'Twin'", 1L, "twin-back"), (90018L, "'Acct11'", 81L, "plan-back"))
    val resumed = refresh()
    withClue(s"$resumed: ") {
      resumed.read should be < stored / 10
      resumed.changes shouldBe 3L
    }
    plans("twin") shouldBe Set("twin-b", "twin-back")

    // Other policies keep the view exact, and STRICT accepts it again.
    Seq("AUTO", "INCREMENTAL", "FULL", "INCREMENTAL STRICT").zipWithIndex.foreach { case (policy, i) =>
      withClue(s"under $policy: ") {
        sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY $policy")
        append((90020L + 2 * i, "'Twin'", 90L + i, s"twin-$i"))
        refreshMv(view)
        assertMvCorrect(view, query)
        sql(s"UPDATE $history SET plan = 'twin-x$i' WHERE row_id = ${90020L + 2 * i}")
        refreshMv(view)
        assertMvCorrect(view, query)
        spark.table(view).columns should not contain hidden
      }
    }
  }

  it("keeps no hidden column where the output, the types or the input leave no use for one") {
    def physical(name: String, definition: String): Seq[String] = {
      sql(s"CREATE MATERIALIZED VIEW $name $strict AS $definition")
      assertMvCorrect(name, definition)
      spark.read.format("delta").load(mvDataLocation(name)).columns.toSeq
    }
    sql("CREATE TABLE whp_raw (id BIGINT, k STRING, d DOUBLE, at TIMESTAMP) USING DELTA")
    sql(s"INSERT INTO whp_raw VALUES (1, 'A', 1.5, ${at(1)}), (2, 'a', 2.5, ${at(2)}), (3, 'A', 3.5, ${at(3)})")
    def ranked(columns: String) =
      s"SELECT $columns FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY at DESC, id DESC, d DESC) AS rn FROM whp_raw) WHERE rn = 1"
    physical("whp_exposed", ranked("k, LOWER(k) AS l, at")) shouldBe Seq("k", "l", "at")
    // A stored row has no order column to compare, or holds a value that a refresh can't compare exactly.
    physical("whp_unordered", ranked("LOWER(k) AS k, id + 1 AS n")) shouldBe Seq("k", "n")
    physical("whp_double", ranked("LOWER(k) AS k, at, d")) shouldBe Seq("k", "at", "d")
    // A subquery's rows name their partition through its star.
    physical("whp_star", ranked("LOWER(k) AS k, at")) shouldBe Seq("k", "at", hidden)

    // A refresh of any of them stays exact.
    sql(s"INSERT INTO whp_raw VALUES (4, 'a', 4.5, ${at(4)}), (5, 'A', 5.5, ${at(3)}), (6, NULL, 6.5, NULL)")
    Seq(
      "whp_exposed"   -> ranked("k, LOWER(k) AS l, at"),
      "whp_unordered" -> ranked("LOWER(k) AS k, id + 1 AS n"),
      "whp_double"    -> ranked("LOWER(k) AS k, at, d"),
      "whp_star"      -> ranked("LOWER(k) AS k, at")
    ).foreach { case (name, definition) =>
      refreshMv(name)
      assertMvCorrect(name, definition)
    }
  }

  it("ranks appended rows of an input without text against the stored rows") {
    val definition =
      """SELECT k % 3 AS bucket, ts, v FROM (
        |  SELECT k, ts, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC, v DESC) AS rn FROM whp_ints
        |) WHERE rn = 1""".stripMargin
    sql("CREATE TABLE whp_ints (k INT, ts INT, v INT, unread INT) USING DELTA")
    sql("INSERT INTO whp_ints SELECT id % 10, id, id, id FROM range(100)")
    sql(s"CREATE MATERIALIZED VIEW whp_numbers $strict AS $definition")
    spark.read.format("delta").load(mvDataLocation("whp_numbers")).columns should contain(hidden)
    // Key 5 ties with its stored row on `ts`, which `v`, a column the view outputs, decides.
    sql("INSERT INTO whp_ints VALUES (4, 200, 1, 0), (1, 1, 1, 0), (5, 95, 96, 0), (13, 7, 7, 0), (NULL, 1, 1, 0)")
    val receipt = sql(s"REFRESH MATERIALIZED VIEW whp_numbers EXPECT QUERY HASH '$hash' IF EXISTS").head()
    assertMvCorrect("whp_numbers", definition)
    val steps = profiled(receipt.getAs[String]("refresh_id"))
    withClue(s"$steps: ") {
      steps should contain key "window_gained_first_rows_stage"
      steps should not contain key("window_selected_rows_stage")
    }
    sql("DELETE FROM whp_ints WHERE k = 4 AND ts = 200")
    sql("REFRESH MATERIALIZED VIEW whp_numbers").collect()
    assertMvCorrect("whp_numbers", definition)
  }
}
