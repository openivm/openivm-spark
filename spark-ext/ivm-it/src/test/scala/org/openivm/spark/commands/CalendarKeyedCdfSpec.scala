package org.openivm.spark.commands

import org.openivm.spark.common.MvCatalog
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import java.time.{LocalDate, ZoneOffset}

class CalendarKeyedCdfSpec extends IvmParitySpecBase("calendar-keyed") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map("spark.sql.session.timeZone" -> "UTC")

  private def checkNextDay(name: String, query: String): Unit = {
    val table   = spark.sessionState.sqlParser.parseTableIdentifier(name)
    val meta    = MvCatalog.lookup(spark, table).get
    val instant = LocalDate.now(ZoneOffset.UTC).plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant
    val program = ClockedCdf
      .prepare(spark, meta.querySql, sql(meta.querySql).queryExecution.analyzed, meta.sourceTables, instant)
      .get
    program.plan.reason shouldBe "calendar_keyed_repair"
    val schemas = meta.sourceTables.map(n => n -> spark.table(n).schema).toMap
    val update  = program.refresh(spark, meta, schemas, Nil, Map.empty, insertOnly = false)
    CommandLocalState.withDmlBypass(update.collect { case u: ClockedCdf.Update => u }.get.write())
    assertMvCorrect(name, query.replace("current_date()", "date_add(current_date(),1)"))
  }

  it("keeps hashed text keys valid across binary display settings without ignoring real binary values") {
    sql("CREATE TABLE hashed_history(k STRING, rev INT, observed DATE) USING DELTA")
    sql("INSERT INTO hashed_history VALUES ('a',1,current_date()),('b',2,current_date())")
    val query = """WITH ranked AS (
      | SELECT k, rev, row_number() OVER (PARTITION BY k ORDER BY rev DESC, md5(k)) AS r
      | FROM hashed_history WHERE observed <= current_date()
      |)
      | SELECT md5(k) AS id, rev FROM ranked WHERE r=1""".stripMargin
    val key     = "spark.sql.binaryOutputStyle"
    val initial = spark.conf.getOption(key)
    try {
      spark.conf.set(key, "HEX")
      sql(s"CREATE MATERIALIZED VIEW hashed_result REFRESH POLICY INCREMENTAL STRICT AS $query")
      sql("INSERT INTO hashed_history VALUES ('a',3,current_date())")
      spark.conf.set(key, "UTF-8")
      refreshMv("hashed_result")
      assertMvCorrect("hashed_result", query)
      FullSourceSnapshot.usesBinary(sql("SELECT md5(cast(X'FF' AS STRING))").queryExecution.analyzed) shouldBe true
      FullSourceSnapshot.usesBinary(sql("SELECT md5(X'FF')").queryExecution.analyzed) shouldBe true
    } finally initial.fold(spark.conf.unset(key))(spark.conf.set(key, _))
  }

  it("preserves constant rows and repairs nested windows on both images and a date change") {
    sql("CREATE TABLE history(k STRING, rev INT, stamp INT, observed DATE) USING DELTA")
    sql("""INSERT INTO history VALUES
      | ('a',1,1,current_date()),('a',1,2,current_date()),('a',2,3,current_date()),
      | ('keep',1,4,current_date()),('b',1,5,current_date()+1),('-1',1,6,current_date()-1)""".stripMargin)
    val q = """WITH ranked AS (
      | SELECT k,rev,stamp,row_number() OVER(PARTITION BY k,rev ORDER BY stamp DESC) AS r
      | FROM history WHERE observed BETWEEN current_date()-1 AND current_date()
      |)
      | SELECT k, stamp, lead(stamp) OVER(PARTITION BY k ORDER BY rev) AS next_value
      | FROM ranked WHERE r=1 UNION ALL SELECT '-1',0,cast(null as int)""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW history_intervals REFRESH POLICY INCREMENTAL STRICT AS $q")
    val start = mvDataVersion("history_intervals")
    sql("UPDATE history SET k='moved' WHERE stamp=2")
    refreshMv("history_intervals")
    assertMvCorrect("history_intervals", q)
    sql("DELETE FROM history WHERE stamp=3")
    refreshMv("history_intervals")
    assertMvCorrect("history_intervals", q)
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1)
      .load(mvDataLocation("history_intervals"))
      .where("k='keep'")
      .count() shouldBe 0L
    checkNextDay("history_intervals", q)
  }

  it("finds changed owners through normalized lookup keys, including unmatched and duplicate rows") {
    sql("CREATE TABLE sales(id INT, sku STRING, d DATE) USING DELTA")
    sql("CREATE TABLE prices(code STRING, p INT) USING DELTA")
    sql(
      "INSERT INTO sales VALUES (1,' A ',current_date()),(2,NULL,current_date()),(3,'b',current_date()-1),(4,'b',current_date()+1)"
    )
    sql("INSERT INTO prices VALUES ('C',1),('b',2)")
    val q = """SELECT s.id,s.sku,p.p FROM sales s LEFT JOIN prices p ON lower(trim(s.sku))=lower(p.code)
      |WHERE s.d BETWEEN current_date()-1 AND current_date()""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW priced REFRESH POLICY INCREMENTAL STRICT AS $q")
    sql("INSERT INTO prices VALUES ('a',7),('A',8)")
    refreshMv("priced")
    assertMvCorrect("priced", q)
    sql("UPDATE sales SET id=11 WHERE id=1")
    sql("DELETE FROM prices WHERE lower(code)='a'")
    refreshMv("priced")
    assertMvCorrect("priced", q)
    checkNextDay("priced", q)
    val unsafe = q.replace("s.d BETWEEN", "date_add(DATE'2020-01-01',coalesce(p.p,0)) BETWEEN")
    CalendarKeyed.plan(
      spark,
      sql(unsafe).queryExecution.analyzed,
      Seq("default.sales", "default.prices"),
      java.time.Instant.now()
    ) shouldBe None
  }
}
