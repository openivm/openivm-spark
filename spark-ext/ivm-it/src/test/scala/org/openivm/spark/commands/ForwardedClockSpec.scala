package org.openivm.spark.commands

import org.openivm.spark.common.{MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ForwardedClockSpec extends IvmParitySpecBase("forward-clock") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map("spark.sql.session.timeZone" -> "UTC", "spark.openivm.profile.refresh" -> "true")
  private def metadata(name: String) =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(name)).get

  it("keeps refreshing a clocked view after ALTER TABLE ADD COLUMNS registers a Spark 4.1 SQL setting") {
    // Spark 4.1 registers this setting's default on a JVM's first ALTER TABLE ADD COLUMNS, here after the
    // view recorded its settings digest.
    val key        = "spark.sql.collation.allowInMapKeys"
    def registered = spark.sessionState.conf.getAllDefinedConfs.exists(_._1 == key)
    val lazily     = spark.version.startsWith("4.1.")
    sql("CREATE TABLE clk_reg_src(id INT, n INT) USING DELTA")
    sql("INSERT INTO clk_reg_src VALUES (1,5),(2,8)")
    val query = "SELECT id, n, current_timestamp() AS seen FROM clk_reg_src"
    sql(s"CREATE MATERIALIZED VIEW clk_reg REFRESH POLICY INCREMENTAL STRICT AS $query")
    metadata("clk_reg").properties.contains(ClockedCdf.Property) shouldBe true
    if (lazily) registered shouldBe false
    sql("CREATE TABLE clk_reg_other(id INT) USING DELTA")
    sql("ALTER TABLE clk_reg_other ADD COLUMNS (note STRING)")
    if (lazily) registered shouldBe true
    sql("INSERT INTO clk_reg_src VALUES (3,9)")
    refreshMv("clk_reg")
    val time   = java.time.Instant.parse(metadata("clk_reg").properties(ClockedCdf.Property).takeWhile(_ != '|'))
    val micros = time.getEpochSecond * 1000000L + time.getNano / 1000
    assertMvCorrect("clk_reg", query.replace("current_timestamp()", s"timestamp_micros($micros)"))
  }

  it("binds a forwarded timestamp to one table version and keeps legacy column names intact") {
    val old = "table:12:13:1234:created"
    ForwardedClock.decode(old, "table", 12L, 13L) shouldBe ForwardedClock.Stamp("1234:created")
    val stamped = "v2:table:12:13:-987654:1234:created"
    ForwardedClock.decode(stamped, "table", 12L, 13L) shouldBe ForwardedClock.Stamp("1234:created", Some(-987654L))
    intercept[IllegalArgumentException](ForwardedClock.decode(stamped, "other", 12L, 13L))
    intercept[IllegalArgumentException](ForwardedClock.decode(stamped, "table", 13L, 14L))
  }

  it("forwards a certified parent timestamp through a strict date-sensitive rank") {
    sql("CREATE TABLE clk_series(region STRING,item INT,observed DATE) USING DELTA")
    sql("""INSERT INTO clk_series VALUES ('a',1,current_date()-3),('a',2,current_date()-8),(NULL,3,NULL)""")
    val parent = """SELECT region,item,observed,current_timestamp() AS placed
       |FROM (SELECT *,row_number() OVER (PARTITION BY region,item ORDER BY observed DESC) rn FROM clk_series) t
       |WHERE rn=1""".stripMargin
    // Cross a real Delta checkpoint after the first clock update. The
    // short-log file list then gives way to Delta's normal snapshot.
    sql(
      s"CREATE MATERIALIZED VIEW clk_daily USING DELTA TBLPROPERTIES ('delta.checkpointInterval'='2') REFRESH POLICY INCREMENTAL STRICT AS $parent"
    )
    val query = """WITH scored AS (
      | SELECT *, datediff(current_date(),observed)>7 AS expired FROM clk_daily)
      | SELECT *, row_number() OVER (PARTITION BY region ORDER BY expired ASC NULLS LAST,placed DESC,item,struct(*)) AS pos,
      | current_timestamp() AS published FROM scored""".stripMargin
    val id = "clk_ranked"
    sql(s"CREATE MATERIALIZED VIEW $id REFRESH POLICY INCREMENTAL STRICT AS $query")
    def check(expectForward: Boolean): Unit = {
      def hits   = RefreshProfileCatalog.scanAll(spark).count(_.stepName == "clock_column_forward")
      val before = hits
      refreshMv(id)
      val m      = metadata(id)
      val time   = java.time.Instant.parse(m.properties(ClockedCdf.Property).takeWhile(_ != '|'))
      val micros = time.getEpochSecond * 1000000L + time.getNano / 1000
      assertMvCorrect(id, query.replace("current_timestamp()", s"timestamp_micros($micros)"))
      // The parent clock and this view's own timestamp both moved.
      m.properties.contains(ForwardedClock.Property) shouldBe false
      (hits - before) shouldBe (if (expectForward) 1 else 0)
      if (expectForward) {
        val steps     = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(id))
        val forwarded = steps.filter(_.stepName == "clock_column_forward").map(_.refreshId).toSet
        steps.exists(s => forwarded(s.refreshId) && s.stepName == "change_images_netted") shouldBe false
      }
    }
    def advance(): Unit = {
      val start  = mvDataVersion("clk_daily")
      val before = spark.table("clk_daily").collect().toSeq
      refreshMv("clk_daily")
      mvDataVersion("clk_daily") shouldBe start + 1
      val after    = spark.table("clk_daily").collect().toSeq
      val m        = metadata("clk_daily")
      val id       = m.properties(org.openivm.spark.common.MvMetadata.TargetDeltaTableIdKey)
      val stamp    = ForwardedClock.decode(m.properties(ForwardedClock.Property), id, start, start + 1)
      val expected = sql("SELECT DISTINCT unix_micros(placed) FROM clk_daily").collect().map(_.getLong(0))
      stamp.micros.toSeq shouldBe expected.toSeq
      val changes = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", start + 1)
        .load(mvDataLocation("clk_daily"))
        .drop("_commit_timestamp", "_commit_version")
      val rows = changes.select("region", "item", "observed", "placed", "_change_type").collect().toSeq
      def tagged(row: org.apache.spark.sql.Row, op: String) = org.apache.spark.sql.Row.fromSeq(row.toSeq :+ op)
      rows should contain theSameElementsAs (before.map(tagged(_, "delete")) ++ after.map(tagged(_, "insert")))
      check(expectForward = true)
    }
    advance()
    advance()
    def replacements = RefreshProfileCatalog
      .scanAll(spark)
      .count(s => s.viewName.endsWith("clk_daily") && s.stepName == "clock_file_replacement")
    if (spark.version.startsWith("4.")) replacements shouldBe 2
    val beforeCheckpointFallback = replacements
    advance()
    replacements shouldBe beforeCheckpointFallback
    sql("INSERT INTO clk_series VALUES ('a',4,current_date())")
    refreshMv("clk_daily")
    check(expectForward = false)
    refreshMv("clk_daily")
    refreshMv("clk_daily")
    check(expectForward = false)
    refreshMv("clk_daily")
    check(expectForward = true)
  }

  it("uses only the covered versions, carries source clocks and preserves outer padding and rank") {
    sql("CREATE TABLE clk_base(id INT, n INT) USING DELTA")
    sql("INSERT INTO clk_base VALUES (1,5),(1,8),(2,9)")
    sql("CREATE MATERIALIZED VIEW clk_rows REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM clk_base")
    for ((name, where) <- Seq("clk_fact" -> "", "clk_lookup" -> "WHERE id=1")) {
      sql(
        s"""CREATE MATERIALIZED VIEW $name REFRESH POLICY AUTO AS
        |SELECT id,n,current_timestamp() AS placed FROM
        |(SELECT *,row_number() OVER(PARTITION BY id ORDER BY n DESC) rn FROM clk_rows $where) t WHERE rn=1""".stripMargin
      )
    }
    val q = """WITH ranked AS (
      | SELECT f.id,f.n, f.placed AS event_clock, d.placed AS lookup_clock,
      | row_number() OVER (PARTITION BY f.id ORDER BY f.placed DESC, d.placed DESC, f.n) rn
      | FROM clk_fact f LEFT JOIN clk_lookup d ON f.id=d.id),
      | combined AS (SELECT id,max(n) n,max(event_clock) AS latest,min(lookup_clock) AS other,
      | concat_ws(',',sort_array(collect_set(cast(n AS STRING)))) AS labels FROM ranked WHERE rn=1 GROUP BY id)
      | SELECT *,current_date() AS report_date,row_number() OVER(ORDER BY n DESC,id) AS position,
      | dense_rank() OVER(ORDER BY n DESC) AS ties,current_timestamp() AS published FROM combined
      | SORT BY position""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW clk_mart REFRESH POLICY AUTO AS $q")
    val id = "clk_mart"
    assert(metadata(id).properties.contains(StatementClockProjection.Property))
    def steps = RefreshProfileCatalog.scanAll(spark).count(_.stepName == "full_refresh_forwarded_clock")
    def check(reused: Boolean): Unit = {
      val before = steps
      val clock  = sql("SELECT max(published) FROM clk_mart").collect().head.getTimestamp(0)
      refreshMv(id)
      val actual   = spark.table(id).drop("published")
      val expected = spark.sql(q).drop("published")
      actual.exceptAll(expected).take(1) shouldBe empty
      expected.exceptAll(actual).take(1) shouldBe empty
      val newClocks = sql("SELECT DISTINCT published FROM clk_mart").collect()
      newClocks.length shouldBe 1
      assert(newClocks.head.getTimestamp(0).after(clock))
      steps shouldBe before + (if (reused) 1 else 0)
    }
    refreshMv("clk_fact")
    refreshMv("clk_lookup")
    assert(metadata("clk_fact").properties.contains(ForwardedClock.Property))
    check(true)
    refreshMv("clk_fact")
    refreshMv("clk_fact")
    check(false)
    sql("INSERT INTO clk_base VALUES (2,25)")
    refreshMv("clk_rows")
    refreshMv("clk_fact")
    assert(!metadata("clk_fact").properties.contains(ForwardedClock.Property))
    check(false)
    refreshMv("clk_fact")
    check(true)
    val old = spark.conf.get("spark.sql.session.timeZone")
    try {
      refreshMv("clk_fact")
      spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
      check(false)
    } finally spark.conf.set("spark.sql.session.timeZone", old)
  }

  it("declines use of the clock in joins, filters, computed fields, grouping or computed ordering") {
    sql("CREATE TABLE clk_table(i INT, ts TIMESTAMP) USING DELTA")
    val source           = WindowRefreshSources.resolve(spark, Seq("clk_table")).get
    def trace(q: String) = ForwardedClock.trace(spark.sql(q).queryExecution.analyzed, source, Map("clk_table" -> "ts"))
    trace("SELECT ts AS t, i AS ts FROM clk_table") shouldBe Map("t" -> "clk_table")
    for (
      q <- Seq(
        "SELECT * FROM clk_table WHERE ts < timestamp '2021-11-18 00:00:00'",
        "SELECT f.i FROM clk_table f JOIN clk_table g ON f.ts=g.ts",
        "SELECT coalesce(ts, timestamp '2022-01-01 01:00:00') FROM clk_table",
        "SELECT count(*) FROM clk_table GROUP BY ts",
        "SELECT row_number() OVER(ORDER BY hour(ts)) FROM clk_table",
        "SELECT row_number() OVER(ORDER BY struct(i,hour(ts))) FROM clk_table",
        "SELECT row_number() OVER(PARTITION BY struct(ts) ORDER BY i) FROM clk_table",
        "SELECT struct(i,ts) AS payload FROM clk_table",
        "SELECT t FROM (SELECT struct(ts,i) AS t FROM clk_table) WHERE t.i > 1",
        "SELECT row_number() OVER(PARTITION BY ts ORDER BY i) FROM clk_table",
        "SELECT min(ts) FILTER(WHERE ts IS NOT NULL) FROM clk_table",
        "SELECT max(ts),sum(CAST(i AS DOUBLE)) FROM clk_table",
        "SELECT max(ts),collect_set(i) FROM clk_table"
      )
    ) withClue(q) { intercept[IllegalArgumentException] { trace(q) } }
  }
}
