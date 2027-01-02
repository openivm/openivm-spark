package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A view under `REFRESH POLICY FULL` computes its rows and writes only those that differ, so the views that read it
  * keep maintaining the changed rows alone, also while the view moves to and from that policy.
  */
class FullPolicyDifferenceCdfSpec extends IvmParitySpecBase("full-policy-difference") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(
      FeatureGate.ProfileRefreshKey                           -> "true",
      FeatureGate.StateSyncAsyncEnabledKey                    -> "false",
      "spark.databricks.delta.retentionDurationCheck.enabled" -> "false"
    )

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, policy: String, body: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $body"
    )

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def rowsAt(view: String, version: Long): DataFrame =
    spark.read.format("delta").option("versionAsOf", version).load(mvDataLocation(view))

  /** The change rows `view`'s table committed after `version`, which must be the difference of its rows. */
  private def changesSince(view: String, version: Long): Long =
    if (mvDataVersion(view) == version) 0L
    else {
      val before = rowsAt(view, version)
      val feed = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", version + 1L)
        .load(mvDataLocation(view))
      def images(kind: String) = feed.where(s"_change_type = '$kind'").select(before.columns.toSeq.map(feed.col): _*)
      val (left, right) =
        (before.unionByName(images("insert")), rowsAt(view, mvDataVersion(view)).unionByName(images("delete")))
      left.exceptAll(right).count() shouldBe 0L
      right.exceptAll(left).count() shouldBe 0L
      feed.count()
    }

  it("writes the rows that differ, and nothing where none does, so that its readers maintain only those") {
    sql("CREATE TABLE fpd_sales (id INT, region STRING, amount INT) USING DELTA")
    sql("INSERT INTO fpd_sales SELECT id, concat('r', id % 100), id FROM range(1000)")
    sql("INSERT INTO fpd_sales SELECT id, NULL, id FROM range(3)")
    val total =
      "SELECT region, amount % 2 AS odd, COUNT(*) AS n, SUM(amount) AS s FROM fpd_sales GROUP BY region, amount % 2"
    val plain = "SELECT region, s FROM fpd_total WHERE n > 1"
    val sums  = "SELECT odd, SUM(s) AS s, COUNT(*) AS regions FROM fpd_total GROUP BY odd"
    create("fpd_total", "FULL", total)
    create("fpd_plain", "INCREMENTAL STRICT", plain)
    create("fpd_sums", "INCREMENTAL STRICT", sums)
    def run(change: String, written: Long): Unit = {
      sql(change)
      val versions = Seq("fpd_total", "fpd_plain").map(v => v -> mvDataVersion(v)).toMap
      refresh("fpd_total") shouldBe "full_refresh_executed"
      Seq("fpd_plain", "fpd_sums").foreach(refresh(_) should (be("incremental_executed") or be("no_pending_deltas")))
      assertMvCorrect("fpd_total", total)
      assertMvCorrect("fpd_plain", plain)
      assertMvCorrect("fpd_sums", sums)
      withClue(s"$change: ") {
        changesSince("fpd_total", versions("fpd_total")) shouldBe written
        changesSince("fpd_plain", versions("fpd_plain")) should be <= written
      }
    }
    // One group gains an amount, one is new, the NULL group changes, and one disappears.
    run("UPDATE fpd_sales SET amount = amount + 2 WHERE id = 5", 2L)
    run("INSERT INTO fpd_sales VALUES (2000, 'new', 1), (2001, NULL, 1)", 3L)
    run("DELETE FROM fpd_sales WHERE region = 'r7'", 1L)
    // Neither the files nor the change rows of the versions the view read before are needed.
    sql("VACUUM fpd_sales RETAIN 0 HOURS")
    run("UPDATE fpd_sales SET id = id + 1", 0L)
  }

  it("replaces rows whose text is not valid UTF-8, and overwrites a view whose rows tie or whose sums round") {
    sql("CREATE TABLE fpb_src (id INT, v STRING, at INT) USING DELTA")
    sql("INSERT INTO fpb_src VALUES (1, CAST(X'61FF' AS STRING), 1), (2, CAST(X'62FF' AS STRING), 1), (3, 'c', 1)")
    val body = "SELECT id, v, hex(v) AS bytes, at FROM fpb_src"
    val tied = "SELECT v FROM (SELECT v, ROW_NUMBER() OVER (ORDER BY at) AS k FROM fpb_src) WHERE k = 1"
    create("fpb_view", "FULL", body)
    create("fpb_tied", "FULL", tied)
    create("fpb_cast", "FULL", "SELECT v, CAST(SUM(CAST(at AS DOUBLE)) AS DECIMAL(18, 2)) AS s FROM fpb_src GROUP BY v")
    val version = mvDataVersion("fpb_view")
    sql("UPDATE fpb_src SET at = 2 WHERE id = 1")
    sql("DELETE FROM fpb_src WHERE id = 2")
    Seq("fpb_view", "fpb_tied", "fpb_cast").foreach(refresh(_) shouldBe "full_refresh_executed")
    assertMvCorrect("fpb_view", body)
    // Delta's own reader of the change feed replaces such bytes, so only count its rows.
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1L)
      .load(mvDataLocation("fpb_view"))
      .count() shouldBe 3L
    sql("SELECT bytes FROM fpb_view WHERE hex(v) = bytes").count() shouldBe 2L
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.stepName == "full_refresh_difference").map(_.viewName)
    steps.count(_.contains("fpb_view")) shouldBe 1
    steps.count(v => v.contains("fpb_tied") || v.contains("fpb_cast")) shouldBe 0
  }

  it("overwrites a view whose own table lost a file") {
    sql("CREATE TABLE fpl_src (id INT, v STRING) USING DELTA")
    sql("INSERT INTO fpl_src SELECT id, concat('v', id) FROM range(50)")
    create("fpl_view", "FULL", "SELECT id, v FROM fpl_src")
    val root =
      new java.io.File(new java.net.URI(DeltaLog.forTable(spark, mvDataLocation("fpl_view")).dataPath.toString))
    val lost = root.listFiles().filter(_.getName.endsWith(".parquet"))
    lost should not be empty
    lost.foreach(_.delete() shouldBe true)
    sql("INSERT INTO fpl_src VALUES (50, 'new')")
    refresh("fpl_view") shouldBe "full_refresh_executed"
    assertMvCorrect("fpl_view", "SELECT id, v FROM fpl_src")
  }

  it("moves a STRICT view to FULL and back while its readers and its own table keep their rows") {
    sql("CREATE TABLE fps_sales (id INT, region STRING, amount INT) USING DELTA")
    sql("INSERT INTO fps_sales SELECT id, concat('r', id % 100), id FROM range(1000)")
    val body   = "SELECT id, region, amount FROM fps_sales WHERE amount % 3 > 0"
    val reader = "SELECT region, SUM(amount) AS s, COUNT(*) AS n FROM fps_rows GROUP BY region"
    create("fps_rows", "INCREMENTAL STRICT", body)
    create("fps_reader", "INCREMENTAL STRICT", reader)
    def replace(policy: String): Unit = sql(
      s"CREATE OR REPLACE MATERIALIZED VIEW fps_rows TBLPROPERTIES " +
        s"('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY $policy AS $body"
    )
    def alter(policy: String): Unit = sql(s"ALTER MATERIALIZED VIEW fps_rows SET REFRESH POLICY $policy")
    def check(outcome: String, written: Long)(change: => Unit): Unit = {
      val location = mvDataLocation("fps_rows")
      val version  = mvDataVersion("fps_rows")
      change
      refresh("fps_rows") should (be(outcome) or be("no_pending_deltas"))
      refresh("fps_reader") should (be("incremental_executed") or be("no_pending_deltas"))
      assertMvCorrect("fps_rows", body)
      assertMvCorrect("fps_reader", reader)
      mvDataLocation("fps_rows") shouldBe location
      changesSince("fps_rows", version) shouldBe written
    }
    Seq[String => Unit](alter, replace).foreach { switch =>
      check("full_refresh_executed", 0L)(switch("FULL"))
      check("full_refresh_executed", 2L)(sql("UPDATE fps_sales SET amount = amount + 3 WHERE id = 10"))
      check("incremental_executed", 2L) {
        sql("UPDATE fps_sales SET amount = amount + 3 WHERE id = 11")
        switch("INCREMENTAL STRICT")
      }
      check("incremental_executed", 2L)(sql("UPDATE fps_sales SET amount = amount + 3 WHERE id = 13"))
    }
    RefreshProfileCatalog.scanAll(spark).count(_.stepName == "full_refresh_difference") should be >= 6
  }

  it("moves a partitioned STRICT view that ranks rows and joins current lookups to FULL and back in place") {
    sql("CREATE TABLE fpr_events (id INT, sub STRING, owner STRING, tenant STRING, at INT, day STRING) USING DELTA")
    sql(
      "INSERT INTO fpr_events SELECT id, concat('s', id % 200), concat('c', id % 30), concat('t', id % 20), id, " +
        "concat('d', id % 4) FROM range(1000)"
    )
    sql("CREATE TABLE fpr_customers (owner STRING, customer INT) USING DELTA")
    sql("INSERT INTO fpr_customers SELECT concat('c', id), id FROM range(25)")
    sql("CREATE TABLE fpr_tenants (tenant STRING, tenant_key INT) USING DELTA")
    sql("INSERT INTO fpr_tenants SELECT concat('t', id), id FROM range(15)")
    val body =
      """WITH ranked AS (
        |  SELECT id, sub, owner, tenant, at, day, ROW_NUMBER() OVER (PARTITION BY sub ORDER BY at DESC, id DESC) AS pick
        |  FROM fpr_events
        |)
        |SELECT r.id, r.sub, c.customer, t.tenant_key, r.at, TRUE AS is_current, r.day
        |FROM ranked r LEFT JOIN fpr_customers c ON r.owner = c.owner LEFT JOIN fpr_tenants t ON r.tenant = t.tenant
        |WHERE r.pick = 1""".stripMargin
    val reader = "SELECT customer, COUNT(*) AS n, SUM(at) AS s FROM fpr_current GROUP BY customer"
    sql(
      s"CREATE MATERIALIZED VIEW fpr_current USING DELTA TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'=" +
        s"'$hash') PARTITIONED BY (day) REFRESH POLICY INCREMENTAL STRICT AS $body"
    )
    create("fpr_reader", "INCREMENTAL STRICT", reader)
    def table = DeltaLog.forTable(spark, mvDataLocation("fpr_current")).update().metadata.id
    val id    = table
    def check(written: Long)(change: => Unit): Unit = {
      val version = mvDataVersion("fpr_current")
      change
      refresh("fpr_current")
      refresh("fpr_reader") should (be("incremental_executed") or be("no_pending_deltas"))
      assertMvCorrect("fpr_current", body)
      assertMvCorrect("fpr_reader", reader)
      table shouldBe id
      changesSince("fpr_current", version) shouldBe written
    }
    def alter(policy: String): Unit = sql(s"ALTER MATERIALIZED VIEW fpr_current SET REFRESH POLICY $policy")
    check(0L)(alter("FULL"))
    check(0L)(alter("FULL"))
    check(2L)(sql("INSERT INTO fpr_events VALUES (5000, 's7', 'c1', 't1', 5000, 'd1')"))
    check(0L)(alter("INCREMENTAL STRICT"))
    check(2L)(sql("INSERT INTO fpr_events VALUES (5001, 's8', 'c1', 't1', 5001, 'd1')"))
  }

  for (shape <- Seq("grouped", "distinct"))
    it(s"moves a $shape STRICT view that stores hidden columns to FULL and back without touching its readers' rows") {
      val p = s"fph_$shape"
      sql(s"CREATE TABLE ${p}_events (arm STRING, sub STRING, at INT, size INT, gone BOOLEAN) USING DELTA")
      sql(
        s"INSERT INTO ${p}_events SELECT concat('A', id % 120), concat('s', id % 30), id, id, id % 11 = 0 " +
          "FROM range(1000)"
      )
      sql(s"CREATE TABLE ${p}_subs (sub STRING, tenant INT, at INT) USING DELTA")
      sql(s"INSERT INTO ${p}_subs SELECT concat('s', id % 25), id % 7, id FROM range(60)")
      val body =
        if (shape == "grouped")
          s"SELECT arm, sub, AVG(CAST(size AS DECIMAL(18, 4))) AS size, MAX(at) AS at FROM ${p}_events GROUP BY arm, sub"
        else
          s"""WITH e AS (
             |  SELECT *, ROW_NUMBER() OVER (PARTITION BY LOWER(arm) ORDER BY at DESC, STRUCT(*)) AS pick FROM ${p}_events
             |), s AS (
             |  SELECT *, ROW_NUMBER() OVER (PARTITION BY sub ORDER BY at DESC, STRUCT(*)) AS pick FROM ${p}_subs
             |)
             |SELECT DISTINCT LOWER(e.arm) AS arm, COALESCE(e.sub, '?') AS sub, e.size, e.at, s.tenant
             |FROM (SELECT * FROM e WHERE pick = 1 AND NOT gone) e
             |LEFT JOIN (SELECT * FROM s WHERE pick = 1) s ON e.sub = s.sub""".stripMargin
      val view = s"${p}_view"
      val readers = Seq(
        s"${p}_rows" -> s"SELECT arm, sub, size FROM $view WHERE at > 100",
        s"${p}_rank" ->
          (s"SELECT sub, arm, at FROM (SELECT sub, arm, at, ROW_NUMBER() OVER (PARTITION BY sub ORDER BY at DESC, arm) AS k " +
            s"FROM $view) WHERE k = 1"),
        s"${p}_look" -> s"SELECT n.sub, n.at AS named, v.arm, v.size FROM ${p}_subs n LEFT JOIN $view v ON n.sub = v.sub"
      )
      create(view, "INCREMENTAL STRICT", body)
      readers.foreach { case (reader, query) => create(reader, "INCREMENTAL STRICT", query) }
      spark.catalog.tableExists(s"${view}__ivm_data") shouldBe true
      def table = DeltaLog.forTable(spark, mvDataLocation(view)).update().metadata.id
      val id    = table
      Seq("FULL", "INCREMENTAL STRICT").foreach { policy =>
        Seq(true, false).foreach { switch =>
          val versions = readers.map { case (reader, _) => reader -> mvDataVersion(reader) }.toMap
          if (switch) sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY $policy")
          else sql(s"UPDATE ${p}_events SET size = size + 1 WHERE at = 998")
          refresh(view)
          assertMvCorrect(view, body)
          table shouldBe id
          readers.foreach { case (reader, query) =>
            withClue(s"$reader, $policy, switch $switch: ") {
              refresh(reader) should (be("incremental_executed") or be("no_pending_deltas") or
                be("runtime_empty_delta_skip"))
              assertMvCorrect(reader, query)
              if (switch) changesSince(reader, versions(reader)) shouldBe 0L
            }
          }
        }
      }
    }
}
