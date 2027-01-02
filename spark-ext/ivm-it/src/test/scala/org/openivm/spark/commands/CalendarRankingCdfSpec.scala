package org.openivm.spark.commands

import org.apache.spark.sql.Row
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{LocalDate, ZoneId}

class CalendarRankingCdfSpec extends IvmParitySpecBase("calendar-ranking") with CdfMode {
  private val zone = "America/Los_Angeles"
  override protected def extraSparkConf: Map[String, String] =
    Map(
      "spark.sql.session.timeZone"   -> zone,
      "spark.sql.shuffle.partitions" -> "8",
      FeatureGate.ProfileRefreshKey  -> "true"
    )

  it("appends new calendar groups and replaces only the previous winner for another insert") {
    sql("CREATE TABLE recent(k INT, id INT, d DATE) USING DELTA")
    sql("INSERT INTO recent VALUES (1,1,current_date()),(NULL,2,current_date())")
    val q = """WITH eligible AS (
              |  SELECT k,id,ROW_NUMBER() OVER (PARTITION BY k ORDER BY id DESC) AS position
              |  FROM recent WHERE d >= date_sub(current_date(), 7)
              |) SELECT k,id FROM eligible WHERE position=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW recent_top REFRESH POLICY INCREMENTAL STRICT AS $q")
    val version = mvDataVersion("recent_top")
    sql("CACHE TABLE recent_top")
    try {
      for (n <- 3 to 4) {
        sql(s"INSERT INTO recent VALUES (2,$n,current_date())")
        refreshMv("recent_top")
        assertMvCorrect("recent_top", q)
      }
    } finally sql("UNCACHE TABLE IF EXISTS recent_top")
    mvDataVersion("recent_top") shouldBe version + 2
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation("recent_top"))
      .select("id", "_change_type")
      .collect()
      .toSeq
    changes should contain theSameElementsAs Seq(
      Row(3, "insert"),
      Row(3, "delete"),
      Row(4, "insert")
    )
    if (spark.version.startsWith("4.")) {
      val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("recent_top")).map(_.stepName)
      steps.count(_ == "slice_append") shouldBe 1
      steps.count(_ == "slice_file_replacement") shouldBe 1
    }
  }

  it("publishes only the repaired calendar lookup groups, including duplicates and NULL keys") {
    sql("CREATE TABLE alerts(id INT, image INT, d DATE) USING DELTA")
    sql("CREATE TABLE owners(image INT, team INT) USING DELTA")
    sql("CREATE TABLE oncall(team INT, name STRING) USING DELTA")
    sql("INSERT INTO alerts VALUES (1,7,current_date()),(2,8,current_date()),(NULL,7,current_date())")
    sql("INSERT INTO owners VALUES (7,4),(8,5)")
    sql("INSERT INTO oncall VALUES (4,'old'),(4,'old'),(5,'fixed')")
    val q = """SELECT a.id, c.name FROM alerts a
              |LEFT JOIN owners o ON a.image=o.image
              |LEFT JOIN oncall c ON o.team=c.team
              |WHERE a.d >= date_sub(current_date(), 7)""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW live_alerts REFRESH POLICY INCREMENTAL STRICT AS $q")
    // A verified maintenance commit must not disqualify the lookup write.
    sql(s"ALTER TABLE delta.`${mvDataLocation("live_alerts")}` SET TBLPROPERTIES ('owner.note'='checked')")
    val start = mvDataVersion("live_alerts")
    sql("DELETE FROM oncall WHERE team=4")
    sql("INSERT INTO alerts VALUES (3,8,current_date())")
    refreshMv("live_alerts")
    assertMvCorrect("live_alerts", q)
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1)
      .load(mvDataLocation("live_alerts"))
      .select("id", "name", "_change_type")
      .collect()
      .toSeq
    changes should contain theSameElementsAs Seq(
      Row(1, "old", "delete"),
      Row(1, "old", "delete"),
      Row(1, null, "insert"),
      Row(null, "old", "delete"),
      Row(null, "old", "delete"),
      Row(null, null, "insert"),
      Row(3, "fixed", "insert")
    )
    if (spark.version.startsWith("4.")) {
      val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("live_alerts")).map(_.stepName)
      steps should contain allOf (
        "calendar_exact_publication",
        "calendar_exact_compare",
        "calendar_exact_files",
        "calendar_exact_write",
        "calendar_exact_changes",
        "calendar_exact_commit"
      )
      steps should contain oneOf ("calendar_exact_retire", "calendar_exact_locate")
    }
  }

  it("uses both images and repairs sibling partitions when only part of the window key is visible") {
    sql("CREATE TABLE deliveries(id INT, k STRING, segment INT, received DATE, completed DATE) USING DELTA")
    sql("""INSERT INTO deliveries VALUES
      |(1,'old',1,current_date(),current_date()), (2,'old',1,current_date(),current_date()),
      |(3,'old',2,current_date(),current_date()), (4,NULL,1,current_date(),current_date()),
      |(5,'fixed',1,current_date(),current_date()), (6,'late',1,current_date(),date_sub(current_date(),1)),
      |(7,'short',1,date_sub(current_date(),2),current_date())""".stripMargin)
    val sqlText = """WITH ranked AS (
      | SELECT k AS key_name, id, completed,
      |   row_number() OVER(PARTITION BY k, segment ORDER BY id DESC, struct(*)) AS position
      | FROM deliveries WHERE received >= date_sub(current_date(),2)
      |)
      |SELECT key_name, id FROM ranked WHERE position=1 AND completed >= date_sub(current_date(),1)""".stripMargin
    val name = "recent_deliveries"
    sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS $sqlText")
    val table = spark.sessionState.sqlParser.parseTableIdentifier(name)
    def meta  = MvCatalog.lookup(spark, table).get
    meta.refreshType shouldBe RefreshTypeCode.WindowPartition
    val start = mvDataVersion(name)
    sql("UPDATE deliveries SET k='moved' WHERE id=2")
    sql("INSERT INTO deliveries VALUES (8,NULL,1,current_date(),current_date())")
    refreshMv(name)
    assertMvCorrect(name, sqlText)
    sql("DELETE FROM deliveries WHERE id IN (2,8)")
    refreshMv(name)
    assertMvCorrect(name, sqlText)
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1)
      .load(mvDataLocation(name))
      .where("key_name = 'fixed'")
      .count() shouldBe 0L
    val stable = mvDataVersion(name)
    refreshMv(name)
    mvDataVersion(name) shouldBe stable

    val tomorrow = LocalDate.now(ZoneId.of(zone)).plusDays(1).atStartOfDay(ZoneId.of(zone)).toInstant
    val analyzed = sql(meta.querySql).queryExecution.analyzed
    val p        = ClockedCdf.prepare(spark, meta.querySql, analyzed, meta.sourceTables, tomorrow).get
    val schemas  = Map(meta.sourceTables.head -> spark.table("deliveries").schema)
    val action   = p.refresh(spark, meta, schemas, Nil, Map.empty, insertOnly = false)
    val update   = action.collect { case u: ClockedCdf.Update => u }.get
    CommandLocalState.withDmlBypass(update.write())
    assertMvCorrect(name, sqlText.replace("current_date()", "date_add(current_date(),1)"))
    // The ranking repair refuses these shapes; only the exact clock-window recompute takes them.
    def reason(q: String) =
      ClockedCdf.prepare(spark, q, sql(q).queryExecution.analyzed, meta.sourceTables).map(_.plan.reason)
    reason(sqlText.replace("PARTITION BY k, segment ", "")) shouldBe Some(ClockWindow.Reason)
    reason(sqlText.replace("SELECT key_name, id", "SELECT id")) shouldBe Some(ClockWindow.Reason)
    reason(sqlText.replace("position=1 AND", "position=1 OR")) shouldBe Some(ClockWindow.Reason)
    reason(sqlText.replace("SELECT key_name, id", "SELECT key_name, id, current_date() AS d")) shouldBe
      Some(ClockWindow.Reason)
  }

  it("uses the same source versions for windowed UNION owner discovery and lookup repair") {
    def arm(i: Int): String = {
      sql(s"CREATE TABLE facts$i(d INT,k INT) USING DELTA")
      sql(s"CREATE TABLE keys$i(k INT,v STRING) USING DELTA")
      sql(s"INSERT INTO facts$i VALUES (1,1),(1,1),(1,2),(2,NULL)")
      sql(s"INSERT INTO keys$i VALUES (1,'a'),(1,'a'),(2,'b')")
      s"""SELECT $i AS kind,f.d,MAX(f.total) AS total,COUNT(DISTINCT b.v) AS matched
         |FROM (SELECT d,k,SUM(COUNT(*)) OVER (PARTITION BY d) AS total FROM facts$i GROUP BY d,k) f
         |LEFT JOIN (SELECT DISTINCT k,v FROM keys$i) b ON f.k=b.k GROUP BY f.d""".stripMargin
    }
    val q = Seq(arm(1), arm(2)).mkString(" UNION ALL ")
    sql(s"CREATE MATERIALIZED VIEW totals REFRESH POLICY INCREMENTAL STRICT AS $q")
    sql("INSERT INTO facts1 VALUES (1,3),(3,2)")
    sql("INSERT INTO keys1 VALUES (3,'c')")
    sql("DELETE FROM keys2 WHERE k=1")
    refreshMv("totals")
    assertMvCorrect("totals", q)
    sql("DELETE FROM facts2 WHERE d=2")
    sql("UPDATE keys1 SET v='b' WHERE k=1")
    refreshMv("totals")
    assertMvCorrect("totals", q)
  }
}
