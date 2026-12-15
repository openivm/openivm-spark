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

  it("advances only an output timestamp and repairs signed array elements with a clock in one write") {
    sql("CREATE TABLE timed_items(k STRING, ids ARRAY<INT>, n INT) USING DELTA")
    sql("INSERT INTO timed_items VALUES ('a', array(7,7), 1), ('b', array(3), 2), (NULL, array(5), 3)")
    val q = """WITH entries AS (
      | SELECT k, v, n FROM timed_items LATERAL VIEW explode(ids) t AS v
      |), picked AS (
      | SELECT *,row_number() OVER (PARTITION BY k,v ORDER BY n DESC) AS r FROM entries
      |)
      | SELECT k,v,n,current_timestamp() AS refreshed FROM picked WHERE r=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW timed_view REFRESH POLICY INCREMENTAL STRICT AS $q")
    val child = "SELECT k, v, refreshed FROM timed_view WHERE v > 3"
    sql(s"CREATE MATERIALIZED VIEW timed_child REFRESH POLICY INCREMENTAL STRICT AS $child")
    val id = spark.sessionState.sqlParser.parseTableIdentifier("timed_view")
    def check(clockOnly: Boolean): Unit = {
      val start = mvDataVersion("timed_view")
      refreshMv("timed_view")
      val meta    = MvCatalog.lookup(spark, id).get
      val instant = java.time.Instant.parse(meta.properties(ClockedCdf.Property).takeWhile(_ != '|'))
      val micros  = org.apache.spark.sql.catalyst.util.DateTimeUtils.instantToMicros(instant)
      mvDataVersion("timed_view") shouldBe start + 1
      meta.properties.contains(ForwardedClock.Property) shouldBe clockOnly
      assertMvCorrect("timed_view", q.replace("current_timestamp()", s"timestamp_micros($micros)"))
      refreshMv("timed_child")
      assertMvCorrect("timed_child", child)
    }
    check(clockOnly = true)
    sql("INSERT INTO timed_items VALUES ('a',array(7,8),4), (NULL,array(5),5)")
    check(clockOnly = false)
    sql("DELETE FROM timed_items WHERE n=4")
    check(clockOnly = false)
    check(clockOnly = true)
    for (
      unsafe <- Seq(
        q.replace("n DESC", "current_timestamp(), n DESC"),
        q.replace("FROM timed_items", "FROM (SELECT * FROM timed_items WHERE n < day(current_date())) items")
      )
    ) {
      val plan = sql(unsafe).queryExecution.analyzed
      CalendarKeyed.plan(spark, plan, Seq("default.timed_items"), java.time.Instant.now()) shouldBe None
    }
  }

  it("traces grouping owners through anti joins, parameter rows and STACK without using clock values as keys") {
    sql("CREATE TABLE rollup_input(k STRING,id INT) USING DELTA")
    sql("CREATE TABLE rollup_excluded(k STRING,id INT) USING DELTA")
    sql("INSERT INTO rollup_input VALUES ('A',1),('A',1),('B',2),(NULL,3)")
    sql("INSERT INTO rollup_excluded VALUES ('B',2)")
    val q = """WITH kept AS (
               | SELECT f.k, count(*) AS n, sum(f.id) AS s
               | FROM rollup_input AS f CROSS JOIN (SELECT 0 AS floor) p
               | WHERE f.id > p.floor AND NOT EXISTS (
               |  SELECT 1 FROM rollup_excluded AS d WHERE d.k=f.k AND d.id=f.id)
               | GROUP BY f.k
               |), metrics AS (
               | SELECT k, STACK(2,'count',n,'sum',s) AS (label,metric) FROM kept
               |)
               |SELECT k,label,metric,CAST(current_timestamp() AS TIMESTAMP) AS stamp FROM metrics""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW live_rollups REFRESH POLICY INCREMENTAL STRICT AS $q")
    val name = spark.sessionState.sqlParser.parseTableIdentifier("live_rollups")
    def check(): Unit = {
      refreshMv("live_rollups")
      val meta    = MvCatalog.lookup(spark, name).get
      val instant = java.time.Instant.parse(meta.properties(ClockedCdf.Property).takeWhile(_ != '|'))
      val micros  = org.apache.spark.sql.catalyst.util.DateTimeUtils.instantToMicros(instant)
      assertMvCorrect("live_rollups", q.replace("current_timestamp()", s"timestamp_micros($micros)"))
    }
    sql("UPDATE rollup_excluded SET k='A',id=1 WHERE id=2")
    check()
    sql("INSERT INTO rollup_input VALUES ('B',2),('C',5)")
    sql("DELETE FROM rollup_excluded")
    check()
    check()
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
