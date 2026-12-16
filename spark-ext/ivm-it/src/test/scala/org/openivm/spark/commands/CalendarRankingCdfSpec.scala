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
    for (n <- 3 to 4) {
      sql(s"INSERT INTO recent VALUES (2,$n,current_date())")
      refreshMv("recent_top")
      assertMvCorrect("recent_top", q)
    }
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

  it("uses both images and repairs sibling partitions when only part of the window key is visible") {
    sql("CREATE TABLE deliveries(id INT, k STRING, segment INT, received DATE, completed DATE) USING DELTA")
    sql("""INSERT INTO deliveries VALUES
      |(1,'old',1,current_date(),current_date()), (2,'old',1,current_date(),current_date()),
      |(3,'old',2,current_date(),current_date()), (4,NULL,1,current_date(),current_date()),
      |(5,'fixed',1,current_date(),current_date()), (6,'late',1,current_date(),date_sub(current_date(),1)),
      |(7,'short',1,date_sub(current_date(),2),current_date())""".stripMargin)
    val sqlText = """WITH ranked AS (
      | SELECT k AS key_name, id, completed,
      |   row_number() OVER(PARTITION BY k, segment ORDER BY id DESC) AS position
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
    def supports(q: String) = ClockedCdf.prepare(spark, q, sql(q).queryExecution.analyzed, meta.sourceTables).nonEmpty
    supports(sqlText.replace("PARTITION BY k, segment ", "")) shouldBe false
    supports(sqlText.replace("SELECT key_name, id", "SELECT id")) shouldBe false
    supports(sqlText.replace("position=1 AND", "position=1 OR")) shouldBe false
    supports(sqlText.replace("SELECT key_name, id", "SELECT key_name, id, current_date() AS d")) shouldBe false
  }
}
