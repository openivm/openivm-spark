package org.openivm.spark.commands

import org.apache.spark.sql.types.{DataType, IntegerType, LongType}
import org.openivm.spark.common.MvCatalog
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class OrdinalSuffixCdfSpec extends IvmParitySpecBase("ordinal-suffix") with CdfMode {
  it("renumbers the suffix after an insertion, key movement or deletion and leaves earlier ranks intact") {
    sql("CREATE TABLE elapsed (day INT, duration INT) USING DELTA")
    sql("INSERT INTO elapsed VALUES (NULL,4),(1,10),(3,12),(3,21),(8,15)")
    val q  = """WITH g AS (SELECT day, SUM(duration) AS seconds FROM elapsed GROUP BY day)
      SELECT ROW_NUMBER() OVER (ORDER BY day) AS id, day, seconds FROM g"""
    val mv = "elapsed_by_day"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $q")
    val id       = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    val baseline = MvCatalog.lookup(spark, id).get
    assertMvCorrect(mv, q)
    sql("INSERT INTO elapsed VALUES (3,1),(6,11)")
    refreshMv(mv)
    assertMvCorrect(mv, q)
    val change = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", baseline.lastVersion + 1L)
      .load(baseline.location)
    change.where("id <= 2").count() shouldBe 0L
    change.where("id > 2").count() should be > 0L
    val beforeAppend = mvDataVersion(mv)
    sql("INSERT INTO elapsed VALUES (9,5)")
    refreshMv(mv)
    assertMvCorrect(mv, q)
    val appended = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", beforeAppend + 1L)
      .load(baseline.location)
    appended.select("day", "_change_type").collect().map(row => row.getInt(0) -> row.getString(1)).toSeq shouldBe
      Seq(9 -> "insert")
    sql("UPDATE elapsed SET day=2 WHERE day=8")
    refreshMv(mv)
    assertMvCorrect(mv, q)
    sql("DELETE FROM elapsed WHERE day IS NULL OR day=3")
    refreshMv(mv)
    assertMvCorrect(mv, q)
  }

  it("propagates a lookup-only change and an empty tail to a consumer") {
    sql("CREATE TABLE releases (k STRING, fk INT) USING DELTA")
    sql("CREATE TABLE actions (fk INT, v INT) USING DELTA")
    sql("INSERT INTO releases VALUES (NULL,1),('a',1),('b',2),('c',2)")
    sql("INSERT INTO actions VALUES (1,9)")
    val q = """WITH a AS (SELECT fk, COUNT(*) AS n FROM actions GROUP BY fk)
      SELECT CAST(ROW_NUMBER() OVER (ORDER BY r.k, a.n) AS INT) AS rank_id, r.k, a.n
      FROM releases r LEFT JOIN a ON r.fk=a.fk"""
    sql(s"CREATE MATERIALIZED VIEW ranked REFRESH POLICY INCREMENTAL STRICT AS $q")
    sql(
      "CREATE MATERIALIZED VIEW active_ranks REFRESH POLICY INCREMENTAL STRICT AS SELECT rank_id,k FROM ranked WHERE n > 0"
    )
    def check(): Unit = {
      refreshMv("ranked")
      refreshMv("active_ranks")
      assertMvCorrect("ranked", q)
      assertMvCorrect("active_ranks", s"SELECT rank_id,k FROM ($q) t WHERE n > 0")
    }
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("ranked")).get
    sql("INSERT INTO actions VALUES (2,1)")
    check()
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", meta.lastVersion + 1L)
      .load(meta.location)
    changes.where("k IS NULL OR k='a'").count() shouldBe 0L
    sql("UPDATE releases SET k='aa' WHERE k='c'")
    check()
    sql("DELETE FROM releases WHERE fk=2")
    check()
  }

  it("keeps a fixed member out of a byte-exact suffix over changed partition winners") {
    sql("CREATE TABLE suffix_members(k STRING, revision INT) USING DELTA")
    sql("INSERT INTO suffix_members VALUES ('a',1),('z',1),(CAST(X'EFBFBD' AS STRING),1)")
    val query = """SELECT ROW_NUMBER() OVER (ORDER BY k) AS pos,k,revision FROM (
                  | SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY revision DESC) AS rn FROM suffix_members
                  |) winners WHERE rn=1
                  |UNION ALL SELECT -1 AS pos,'z' AS k,0 AS revision""".stripMargin
    val mv = "suffix_winners"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    val start = mvDataVersion(mv)
    sql("INSERT INTO suffix_members VALUES ('z',2),(CAST(X'80' AS STRING),1)")
    refreshMv(mv)
    assertMvCorrect(mv, query)
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1L)
      .load(mvDataLocation(mv))
      .where("pos = -1 OR k = 'a'")
      .count() shouldBe 0L
  }

  it("renumbers a partitioned result by both grouped keys when empty and NULL match the same lookup") {
    val src = "osc_grouped_measure"
    val mv  = "osc_grouped_rank"
    sql(s"CREATE TABLE $src (g INT, tag STRING, id INT, tick INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,null,1,1,10),(1,'',2,1,20),(2,'z',3,1,30)")
    val query = s"""WITH winners AS (
        | SELECT *, ROW_NUMBER() OVER(PARTITION BY g,tag,id ORDER BY tick DESC,v) r FROM $src
        |), a AS (
        | SELECT g,tag,SUM(CAST(v AS DOUBLE)) AS score FROM winners WHERE r=1 GROUP BY g,tag
        |), b AS (
        | SELECT g,tag,MAX(v) AS observed FROM winners WHERE r=1 GROUP BY g,tag
        |)
        |SELECT ROW_NUMBER() OVER(ORDER BY a.g,a.tag) pos,a.g,a.tag,a.score,b.observed
        |FROM a LEFT JOIN b ON a.g=b.g AND COALESCE(a.tag,'')=COALESCE(b.tag,'')""".stripMargin
    val oracle = query.replace("ORDER BY a.g,a.tag)", "ORDER BY a.g,a.tag,b.g,b.tag)")
    val create = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $mv REFRESH POLICY INCREMENTAL STRICT AS $query"
    sql("EXPLAIN " + create).head().getAs[String]("explain") should include("\"eligible\":true")
    sql(create)
    assertMvCorrect(mv, oracle)
    sql(s"INSERT INTO $src VALUES (1,'',2,2,25)")
    refreshMv(mv)
    assertMvCorrect(mv, oracle)
    sql(s"REFRESH MATERIALIZED VIEW $mv FULL")
    assertMvCorrect(mv, oracle)
    sql(s"DELETE FROM $src WHERE tag IS NULL")
    refreshMv(mv)
    assertMvCorrect(mv, oracle)
    sql(create).head().getAs[String]("outcome") shouldBe "create_already_exists"
  }

  it("rejects consumed ranks and missing or transformed ordering keys") {
    val g                  = "(SELECT k,count(*) n FROM VALUES(1),(2) t(k) GROUP BY k) g"
    val rank               = "ROW_NUMBER() OVER (ORDER BY k)"
    def analyze(q: String) = OrdinalSuffix.analyze(sql(q).queryExecution.analyzed)
    analyze(s"SELECT k, $rank AS id FROM $g").isDefined shouldBe true
    analyze(s"SELECT k, $rank + 1 AS id FROM $g") shouldBe None
    analyze(s"SELECT n, $rank AS id FROM $g") shouldBe None
    analyze(s"SELECT k, ROW_NUMBER() OVER (ORDER BY k + 1) AS id FROM $g") shouldBe None
    analyze(s"SELECT * FROM (SELECT k, $rank AS id FROM $g) t WHERE id=1") shouldBe None
    analyze(s"SELECT k, $rank AS id, $rank AS other FROM $g") shouldBe None
  }

  it("stores the BIGINT a ranking key is cast to, through refreshes that renumber it") {
    sql("CREATE TABLE rankcast_rel (k STRING, fk INT) USING DELTA")
    sql("CREATE TABLE rankcast_act (fk INT, v INT) USING DELTA")
    sql("CREATE TABLE rankcast_days (day INT, duration INT) USING DELTA")
    sql("INSERT INTO rankcast_rel VALUES (NULL,1),('a',1),('b',2),('c',2)")
    sql("INSERT INTO rankcast_act VALUES (1,9)")
    sql("INSERT INTO rankcast_days VALUES (NULL,4),(1,10),(3,12),(3,21),(8,15)")
    def joined(typed: String) =
      s"""WITH a AS (SELECT fk, COUNT(*) AS n FROM rankcast_act GROUP BY fk)
      SELECT CAST(ROW_NUMBER() OVER (ORDER BY r.k, a.n) AS $typed) AS rank_id, r.k, a.n
      FROM rankcast_rel r LEFT JOIN a ON r.fk=a.fk"""
    val daily =
      """WITH g AS (SELECT day, SUM(duration) AS seconds FROM rankcast_days GROUP BY day)
      SELECT CAST(ROW_NUMBER() OVER (ORDER BY day) AS BIGINT) AS rank_id, day, seconds FROM g"""
    val plain =
      "SELECT CAST(ROW_NUMBER() OVER (ORDER BY day, duration) AS BIGINT) AS rank_id, day, duration FROM rankcast_days"
    val views: Seq[(String, String, String, DataType)] = Seq(
      ("rankcast_joined_a", "AUTO", joined("BIGINT"), LongType),
      ("rankcast_joined_s", "INCREMENTAL STRICT", joined("BIGINT"), LongType),
      ("rankcast_daily_a", "AUTO", daily, LongType),
      ("rankcast_daily_s", "INCREMENTAL STRICT", daily, LongType),
      ("rankcast_daily_f", "FULL", daily, LongType),
      ("rankcast_plain_a", "AUTO", plain, LongType),
      ("rankcast_int_a", "AUTO", joined("INT"), IntegerType)
    )
    views.foreach { case (view, policy, query, _) =>
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY $policy AS $query")
    }
    sql("ALTER MATERIALIZED VIEW rankcast_daily_f SET REFRESH POLICY AUTO")
    // Each view's key has the type Spark evaluates its definition to, in the view and in the table that stores it.
    def check(step: String): Unit = {
      withClue(s"after $step: ") {
        views.map { case (view, _, query, _) =>
          val stored = spark.read.format("delta").load(mvDataLocation(view)).schema("rank_id").dataType
          (view, spark.sql(query).schema("rank_id").dataType, spark.table(view).schema("rank_id").dataType, stored)
        } shouldBe views.map { case (view, _, _, typed) => (view, typed, typed, typed) }
      }
      views.foreach { case (view, _, query, _) => assertMvCorrect(view, query) }
    }
    check("CREATE")
    Seq(
      "INSERT INTO rankcast_rel VALUES ('a0',1),('a1',3)",
      "INSERT INTO rankcast_days VALUES (2,3),(6,11)",
      "INSERT INTO rankcast_act VALUES (2,1)",
      "UPDATE rankcast_rel SET k='aa' WHERE k='c'",
      "DELETE FROM rankcast_days WHERE day=1"
    ).foreach { change =>
      sql(change)
      views.foreach { case (view, _, _, _) => refreshMv(view) }
      check(change)
    }
  }

  it("stores the BIGINT of a ranking key ordered by several keys and a STRUCT(*) tiebreaker") {
    sql(
      "CREATE TABLE rankcast_alerts (snapshot_date_key INT, vmss_name STRING, severity_key INT, hits INT) USING DELTA"
    )
    sql(
      """INSERT INTO rankcast_alerts VALUES (20260101,'vm-a',2,5),(20260101,'vm-a',2,3),(20260101,'vm-b',1,4),
        |(20260102,'vm-a',3,1),(20260103,'vm-c',1,7)""".stripMargin
    )
    val key =
      "CAST(ROW_NUMBER() OVER (ORDER BY a.snapshot_date_key, a.vmss_name, a.severity_key, STRUCT(*)) AS BIGINT)"
    val columns = "a.snapshot_date_key, a.vmss_name, a.severity_key, a.hits"
    val rows    = s"SELECT $key AS alert_key, $columns FROM rankcast_alerts a"
    val grouped =
      s"""WITH a AS (SELECT snapshot_date_key, vmss_name, severity_key, SUM(hits) AS hits FROM rankcast_alerts
         |GROUP BY snapshot_date_key, vmss_name, severity_key) SELECT $key AS alert_key, $columns FROM a""".stripMargin
    val views = Seq(
      ("rankcast_alerts_s", "INCREMENTAL STRICT", rows),
      ("rankcast_grouped_s", "INCREMENTAL STRICT", grouped),
      ("rankcast_alerts_a", "AUTO", rows)
    )
    views.foreach { case (view, policy, query) =>
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY $policy AS $query")
    }
    def check(step: String): Unit = {
      withClue(s"after $step: ") {
        views.map { case (view, _, query) =>
          val stored = spark.read.format("delta").load(mvDataLocation(view)).schema("alert_key").dataType
          (view, spark.sql(query).schema("alert_key").dataType, spark.table(view).schema("alert_key").dataType, stored)
        } shouldBe views.map { case (view, _, _) => (view, LongType, LongType, LongType) }
      }
      views.foreach { case (view, _, query) => assertMvCorrect(view, query) }
    }
    check("CREATE")
    // Rows that tie on the three keys take their order from STRUCT(*).
    Seq(
      "INSERT INTO rankcast_alerts VALUES (20251231,'vm-z',1,2),(20260102,'vm-a',3,9)",
      "UPDATE rankcast_alerts SET snapshot_date_key=20251230 WHERE vmss_name='vm-c'",
      "DELETE FROM rankcast_alerts WHERE vmss_name='vm-b'"
    ).foreach { change =>
      sql(change)
      views.foreach { case (view, _, _) => refreshMv(view) }
      check(change)
    }
  }
}
