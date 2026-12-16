package org.openivm.spark.commands

import org.openivm.spark.common.{MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{LocalDate, ZoneId}

class CalendarRankingCdfSpec extends IvmParitySpecBase("calendar-ranking") with CdfMode {
  private val zone                                           = "America/Los_Angeles"
  override protected def extraSparkConf: Map[String, String] = Map("spark.sql.session.timeZone" -> zone)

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
