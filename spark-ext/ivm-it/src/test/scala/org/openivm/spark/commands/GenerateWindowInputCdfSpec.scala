package org.openivm.spark.commands

import org.apache.spark.sql.Row
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A window can read the rows a LATERAL VIEW generates, such as an unpivot with STACK or a list split with EXPLODE.
  * Each generated row comes from one input row, so a refresh repairs the partitions of the changed input rows,
  * directly, after a join and in one branch of a UNION ALL (#403).
  */
class GenerateWindowInputCdfSpec extends IvmParitySpecBase("generate-window-input") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false", FeatureGate.ProfileRefreshKey -> "true")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def maintains(views: Seq[(String, String)], changes: Seq[String]): Unit = {
    views.foreach { case (view, query) =>
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
      assertMvCorrect(view, query)
    }
    changes.foreach { change =>
      sql(change)
      views.foreach { case (view, query) =>
        withClue(s"$view after $change: ") {
          // A change to a table the view doesn't read leaves it with nothing to refresh.
          Seq("incremental_executed", "no_pending_deltas", "cdf_net_zero_skip") should contain(
            refresh(view).getAs[String]("outcome")
          )
          assertMvCorrect(view, query)
        }
      }
    }
  }

  it("keeps the latest unpivoted value per key directly, after a join and in one branch of a UNION ALL") {
    sql("CREATE TABLE gwi_a_g (k STRING, d DATE, a INT, b INT) USING DELTA")
    sql("CREATE TABLE gwi_a_h (k STRING, d DATE, c INT) USING DELTA")
    sql("CREATE TABLE gwi_a_dim (k STRING, ck STRING) USING DELTA")
    sql("INSERT INTO gwi_a_g VALUES ('x', DATE'2026-12-20', 1, 2)")
    sql("INSERT INTO gwi_a_h VALUES ('x', DATE'2026-12-20', 5)")
    sql("INSERT INTO gwi_a_dim VALUES ('x', 'cx'), ('y', 'cy')")
    val stack = "LATERAL VIEW STACK(2, 'A', g.a, 'B', g.b) s AS code, n"
    maintains(
      Seq(
        "gwi_a_direct" -> s"""SELECT * FROM (
           | SELECT g.k, g.d, code, n, ROW_NUMBER() OVER (PARTITION BY g.k, g.d, code ORDER BY n DESC, STRUCT(*)) AS rn
           | FROM gwi_a_g g $stack
           |) WHERE rn = 1""".stripMargin,
        "gwi_a_joined" -> s"""SELECT * FROM (
           | SELECT x.ck, g.d, code, n, ROW_NUMBER() OVER (PARTITION BY x.ck, g.d, code ORDER BY n DESC, STRUCT(*)) AS rn
           | FROM gwi_a_g g INNER JOIN gwi_a_dim x ON g.k = x.k $stack
           |) WHERE rn = 1""".stripMargin,
        "gwi_a_union" -> s"""SELECT * FROM (
           | SELECT *, ROW_NUMBER() OVER (PARTITION BY k, d, code ORDER BY n DESC, STRUCT(*)) AS rn FROM (
           |  SELECT g.k, g.d, code, n FROM gwi_a_g g $stack
           |  UNION ALL
           |  SELECT h.k, h.d, 'C' AS code, h.c AS n FROM gwi_a_h h
           | )
           |) WHERE rn = 1""".stripMargin
      ),
      Seq(
        "INSERT INTO gwi_a_g VALUES ('y', DATE'2026-12-21', 3, 4), ('x', DATE'2026-12-20', 7, 0)",
        "INSERT INTO gwi_a_h VALUES ('y', DATE'2026-12-21', 6)",
        "UPDATE gwi_a_g SET b = 9 WHERE k = 'x' AND a = 1",
        "DELETE FROM gwi_a_g WHERE a = 7",
        "INSERT INTO gwi_a_dim VALUES ('z', 'cz')",
        "INSERT INTO gwi_a_g VALUES ('z', DATE'2026-12-22', 1, 1)",
        "DELETE FROM gwi_a_h"
      )
    )
  }

  it("appends disjoint exploded digest winners but repairs a colliding day and a changed lookup") {
    val view = "gwi_digest"
    sql("CREATE TABLE gwi_sku (sku STRING, zones STRING, day STRING, seen INT) USING DELTA")
    sql("CREATE TABLE gwi_quota (sku STRING, day STRING, available INT) USING DELTA")
    sql("INSERT INTO gwi_sku VALUES ('a', 'x,y', 'day1', 1), ('b||z', 'q', 'day1', 1)")
    sql("INSERT INTO gwi_quota VALUES ('a', 'day1', 3)")
    val body = """WITH exploded AS (SELECT sku, zone, day, seen FROM gwi_sku
                 | LATERAL VIEW EXPLODE(SPLIT(zones, ',')) z AS zone),
                 | keyed AS (SELECT SHA2(CONCAT_WS('||', s.sku, s.zone, s.day), 256) AS k,
                 | s.sku, s.zone, s.day, s.seen, q.available FROM exploded s
                 | LEFT JOIN gwi_quota q ON s.sku = q.sku AND s.day = q.day),
                 | ranked AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY seen DESC, STRUCT(*)) AS rn
                 | FROM keyed)
                 | SELECT k, sku, zone, day, seen, available FROM ranked WHERE rn = 1 SORT BY day, sku""".stripMargin
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $body"
    )
    def steps(step: String): Int =
      RefreshProfileCatalog.scanAll(spark).count(r => r.viewName.endsWith(view) && r.stepName == step)
    sql("INSERT INTO gwi_sku VALUES ('a', 'x,x,y', 'day2', 2), ('a', 'x', 'day2', 3)")
    sql("INSERT INTO gwi_quota VALUES ('a', 'day2', 4)")
    refresh(view)
    assertMvCorrect(view, body)
    steps("slice_append") shouldBe 1
    steps("window_changed_keys_stage") shouldBe 0

    sql("INSERT INTO gwi_sku VALUES ('b', 'z||q', 'day1', 4), ('c', 'x', 'day3', 1)")
    refresh(view)
    assertMvCorrect(view, body)
    steps("slice_append") shouldBe 1
    sql("UPDATE gwi_quota SET available = 0 WHERE day = 'day2'")
    refresh(view)
    assertMvCorrect(view, body)
    steps("slice_append") shouldBe 1
  }

  it("appends rank winners from disjoint input files without treating a digest as its source tuple") {
    val stats    = "spark.databricks.delta.stats.collect"
    val previous = spark.conf.getOption(stats)
    spark.conf.set(stats, "true")
    try {
      val view = "gwi_cut_mv"
      sql(
        "CREATE TABLE gwi_cut_l (sku STRING, zones STRING, day STRING, seen INT) USING DELTA TBLPROPERTIES ('delta.dataSkippingNumIndexedCols'='4')"
      )
      sql(
        "CREATE TABLE gwi_cut_r (sku STRING, day STRING, v INT) USING DELTA TBLPROPERTIES ('delta.dataSkippingNumIndexedCols'='3')"
      )
      sql("""INSERT INTO gwi_cut_l SELECT concat('item', id), 'x,y', 'old', cast(id as int) FROM range(2000)""")
      sql("""INSERT INTO gwi_cut_r SELECT concat('item', id), 'old', cast(id as int) FROM range(2000)""")
      sql("INSERT INTO gwi_cut_l VALUES ('a', 'x', 'b||late', 1)")
      val body = """WITH z AS (SELECT sku, zone, day, seen FROM gwi_cut_l
                   | LATERAL VIEW EXPLODE(SPLIT(zones, ',')) e AS zone),
                   | q AS (SELECT *, row_number() OVER (PARTITION BY sku, day ORDER BY v DESC) AS n FROM gwi_cut_r),
                   | joined AS (SELECT sha2(concat_ws('||', z.sku, z.zone, z.day), 256) AS k,
                   | z.sku, z.zone, z.day, z.seen, q.v FROM z LEFT JOIN q
                   | ON z.sku=q.sku AND z.day=q.day AND q.n=1),
                   | ranked AS (SELECT *, row_number() OVER (PARTITION BY k ORDER BY seen DESC, struct(*)) AS n
                   | FROM joined) SELECT k, sku, zone, day, seen, v FROM ranked WHERE n=1 SORT BY day""".stripMargin
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $body"
      )
      def check(): Unit = {
        refresh(view)
        assertMvCorrect(view, body)
      }
      def appends: Int = RefreshProfileCatalog
        .scanAll(spark)
        .count(r =>
          r.viewName.endsWith(view) && r.stepName == "window_execution_scope" &&
            r.detail.contains("scope=disjoint_input_slice")
        )
      sql("INSERT INTO gwi_cut_l VALUES ('fresh','x,x,y','new',1), ('fresh','x','new',2), (NULL,'y','new',3)")
      sql("INSERT INTO gwi_cut_r VALUES ('fresh','new',5), ('fresh','new',6), (NULL,'new',9)")
      check()
      appends shouldBe 1
      sql("INSERT INTO gwi_cut_l VALUES ('a','x||b','late',7)")
      sql("INSERT INTO gwi_cut_r VALUES ('a','late',42)")
      check()
      appends shouldBe 1
      RefreshProfileCatalog
        .scanAll(spark)
        .count(r => r.viewName.endsWith(view) && r.stepName == "window_append_candidates_stage") shouldBe 2
      sql("INSERT INTO gwi_cut_l VALUES ('item1','x','old',3000)")
      sql("INSERT INTO gwi_cut_r VALUES ('item1','old',4000)")
      check()
      appends shouldBe 1
      sql("UPDATE gwi_cut_l SET day=NULL WHERE seen=7")
      sql("DELETE FROM gwi_cut_r WHERE v=6 AND day='new'")
      check()
      sql("INSERT INTO gwi_cut_l SELECT concat('bulk',id),'x','later',cast(id as int) FROM range(5000)")
      sql("INSERT INTO gwi_cut_r SELECT concat('bulk',id),'later',cast(id as int) FROM range(5000)")
      check()
      appends shouldBe 1
    } finally previous.fold(spark.conf.unset(stats))(v => spark.conf.set(stats, v))
  }

  it("keeps ranked owners exact when Delta stores empty text partitions as null") {
    val stats    = "spark.databricks.delta.stats.collect"
    val previous = spark.conf.getOption(stats)
    spark.conf.set(stats, "true")
    try {
      val view  = "gwi_partition_mv"
      val props = "USING DELTA TBLPROPERTIES ('delta.dataSkippingNumIndexedCols'='8')"
      sql(s"CREATE TABLE gwi_partition_l (id INT, k STRING, k2 STRING, day STRING, score INT) $props")
      sql(s"CREATE TABLE gwi_partition_r (id INT, day STRING, payload INT) $props")
      sql("INSERT INTO gwi_partition_l SELECT cast(id as int), 'seed','seed','old',1 FROM range(20,2020)")
      sql("INSERT INTO gwi_partition_r SELECT cast(id as int),'old',cast(id as int) FROM range(20,2020)")
      sql("""INSERT INTO gwi_partition_l VALUES
            |(1,'','x','old',1),(2,NULL,'x','old',2),(3,'','x','old',3),(3,NULL,'x','old',4),
            |(4,'',NULL,'old',5),(4,NULL,'','old',6)""".stripMargin)
      sql("INSERT INTO gwi_partition_r VALUES (1,'old',1),(2,'old',2),(3,'old',3),(4,'old',4)")
      val body = """WITH z AS (SELECT id,part AS k,k2,day,score FROM gwi_partition_l
                   | LATERAL VIEW EXPLODE(ARRAY(k)) e AS part),
                   | q AS (SELECT *,row_number() OVER (PARTITION BY id,day ORDER BY payload DESC) rn FROM gwi_partition_r),
                   | joined AS (SELECT l.id,l.k,l.k2,l.day,l.score,r.payload FROM z l
                   | LEFT JOIN q r ON l.id=r.id AND l.day=r.day AND r.rn=1),
                   | ranked AS (SELECT *,row_number() OVER (PARTITION BY id,k,k2 ORDER BY score DESC,struct(*)) n
                   | FROM joined) SELECT id,k,k2,day,score,payload FROM ranked WHERE n=1 SORT BY day""".stripMargin
      sql(
        s"CREATE MATERIALIZED VIEW $view USING DELTA TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"PARTITIONED BY (k,k2) REFRESH POLICY INCREMENTAL STRICT AS $body"
      )
      // A full Delta write normalizes partition strings after, not before, the window selects its winners.
      val expected = s"SELECT id,nullif(k,'') k,nullif(k2,'') k2,day,score,payload FROM ($body)"
      assertMvCorrect(view, expected)
      sql("INSERT INTO gwi_partition_l VALUES (1,'','x','day1',10)")
      sql("INSERT INTO gwi_partition_r VALUES (1,'day1',10)")
      refresh(view)
      assertMvCorrect(view, expected)
      sql("""INSERT INTO gwi_partition_l VALUES
            |(2,NULL,'x','day2',20),(3,'','x','day2',30),(3,NULL,'x','day2',40),
            |(4,'',NULL,'day2',50),(4,NULL,'','day2',60)""".stripMargin)
      sql("INSERT INTO gwi_partition_r VALUES (2,'day2',20),(3,'day2',30),(4,'day2',40)")
      refresh(view)
      assertMvCorrect(view, expected)
      sql("INSERT INTO gwi_partition_l VALUES (3,'','x','day3',31),(4,NULL,'','day3',61)")
      sql("INSERT INTO gwi_partition_r VALUES (3,'day3',31),(4,'day3',61)")
      refresh(view)
      assertMvCorrect(view, expected)
      val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(view))
      steps.exists(_.stepName == "window_append_candidates_stage") shouldBe true
      val scopes = steps.filter(_.stepName == "window_execution_scope").map(_.detail)
      scopes.exists(_.contains("scope=stored_partition_owners")) shouldBe true
    } finally previous.fold(spark.conf.unset(stats))(v => spark.conf.set(stats, v))
  }

  it("keeps the latest row per exploded value, with and without a key the input row carries") {
    sql("CREATE TABLE gwi_b_rows (id INT, zones STRING, seen INT) USING DELTA")
    sql("INSERT INTO gwi_b_rows VALUES (1, 'a,b', 1), (2, 'b', 2), (3, 'c,a', 3)")
    val zone = "LATERAL VIEW EXPLODE(SPLIT(r.zones, ',')) z AS zone"
    maintains(
      Seq(
        "gwi_b_by_zone" -> s"""SELECT zone, id, seen FROM (
           | SELECT zone, r.id, r.seen, ROW_NUMBER() OVER (PARTITION BY zone ORDER BY r.seen DESC, STRUCT(*)) AS rn
           | FROM gwi_b_rows r $zone
           |) WHERE rn = 1""".stripMargin,
        "gwi_b_by_row" -> s"""SELECT r.id, zone, r.seen,
           | COUNT(*) OVER (PARTITION BY r.id) AS zones_of_row,
           | ROW_NUMBER() OVER (PARTITION BY r.id, zone ORDER BY r.seen, STRUCT(*)) AS copy
           |FROM gwi_b_rows r $zone""".stripMargin
      ),
      Seq(
        "INSERT INTO gwi_b_rows VALUES (4, 'b,d', 4), (1, 'a', 0)",
        "UPDATE gwi_b_rows SET zones = 'd' WHERE id = 2",
        "UPDATE gwi_b_rows SET seen = 9 WHERE id = 3",
        "DELETE FROM gwi_b_rows WHERE id = 4",
        "INSERT INTO gwi_b_rows VALUES (5, 'a,a', 5)"
      )
    )
  }
}
