package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import java.time.{Instant, LocalDate, ZoneOffset}
import java.time.temporal.ChronoUnit

class CalendarKeyedCdfSpec extends IvmParitySpecBase("calendar-keyed") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map("spark.sql.session.timeZone" -> "UTC", "spark.openivm.profile.refresh" -> "true")

  /** `query` with its clock reads at `instant` in the session time zone, as a refresh at `instant` reads them. */
  private def atInstant(query: String, instant: Instant): String = {
    val micros = DateTimeUtils.instantToMicros(instant)
    query
      .replace("current_timestamp()", s"timestamp_micros($micros)")
      .replace("current_date()", s"CAST(timestamp_micros($micros) AS DATE)")
  }

  /** `query` at the instant the view's last refresh read the clock. Reading the clock again can cross midnight. */
  private def atRefreshClock(view: String, query: String): String = {
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    atInstant(query, Instant.parse(meta.properties(ClockedCdf.Property).takeWhile(_ != '|')))
  }

  /** Refreshes `name` at the start of the day `days` after today, checks it there and returns that instant. */
  private def checkNextDay(
      name: String,
      query: String,
      reason: String = "calendar_keyed_repair",
      days: Int = 1,
      keyPredicate: org.apache.spark.sql.DataFrame => Option[String] = _ => None
  ): Instant = {
    val table   = spark.sessionState.sqlParser.parseTableIdentifier(name)
    val meta    = MvCatalog.lookup(spark, table).get
    val instant = LocalDate.now(ZoneOffset.UTC).plusDays(days).atStartOfDay(ZoneOffset.UTC).toInstant
    val program = ClockedCdf
      .prepare(spark, meta.querySql, sql(meta.querySql).queryExecution.analyzed, meta.sourceTables, instant)
      .get
    program.plan.reason shouldBe reason
    val schemas = meta.sourceTables.map(n => n -> spark.table(n).schema).toMap
    val update  = program.refresh(spark, meta, schemas, Nil, Map.empty, insertOnly = false, keyPredicate = keyPredicate)
    CommandLocalState.withDmlBypass(update.collect { case u: ClockedCdf.Update => u }.get.write())
    assertMvCorrect(name, atInstant(query, instant))
    instant
  }

  it("repairs window partitions through derived lookups and a second matching hop") {
    sql("CREATE TABLE items(item INT, area STRING, member INT) USING DELTA")
    sql("CREATE TABLE people(member INT, manager INT, rev INT) USING DELTA")
    sql("CREATE TABLE titles(manager INT, label STRING) USING DELTA")
    sql("INSERT INTO items VALUES (1,'a',1),(2,'a',2),(3,NULL,3),(4,'z',1),(5,'b',NULL)")
    sql("INSERT INTO people VALUES (1,9,1),(1,8,2),(2,NULL,1)")
    sql("INSERT INTO titles VALUES (8,'A'),(8,'A'),(9,'B'),(7,'C')")
    val query = """WITH ranked AS (
        | SELECT *, row_number() OVER (PARTITION BY area ORDER BY item, member) as pos FROM items
        |), names AS (
        | SELECT *, row_number() OVER (PARTITION BY member ORDER BY rev DESC, manager) as newest FROM people
        |)
        |SELECT i.area AS location, i.pos, i.item, t.label, current_timestamp() AS checked
        |FROM ranked i LEFT JOIN names p ON i.member = p.member AND p.newest=1
        |LEFT JOIN titles t ON t.manager = p.manager""".stripMargin
    val plan    = sql(query).queryExecution.analyzed
    val sources = Seq("default.items", "default.people", "default.titles")
    ClockedLookupWindows
      .plan(spark, plan, sources, java.time.Instant.now())
      .get
      .reason shouldBe "clocked_lookup_windows"
    sql(s"CREATE MATERIALIZED VIEW timed_hops REFRESH POLICY INCREMENTAL STRICT AS $query")
    def check(): Unit = {
      refreshMv("timed_hops")
      assertMvCorrect("timed_hops", atRefreshClock("timed_hops", query))
    }
    sql("UPDATE titles SET manager=7 WHERE manager=8")
    check()
    sql("INSERT INTO people VALUES (3,7,1),(2,9,2)")
    sql("UPDATE items SET area=NULL WHERE item=2")
    check()
    sql("DELETE FROM people WHERE member=1 AND rev=2")
    sql("DELETE FROM items WHERE item=4")
    sql("UPDATE titles SET label='new' WHERE manager=9")
    check()
    checkNextDay("timed_hops", query, "clocked_lookup_windows")
    for (
      invalid <- Seq(
        query.replace("PARTITION BY area ", ""),
        query.replace("i.area AS location", "p.member AS location"),
        query.replace("LEFT JOIN titles", "FULL OUTER JOIN titles")
      )
    ) {
      ClockedLookupWindows.plan(
        spark,
        sql(invalid).queryExecution.analyzed,
        sources,
        java.time.Instant.now()
      ) shouldBe None
    }
  }

  it("finds old and new pattern matches and hash-key exclusions before ranking") {
    sql("CREATE TABLE listed(k BIGINT, uri STRING) USING DELTA")
    sql("CREATE TABLE paths(uri STRING) USING DELTA")
    sql("CREATE TABLE patterns(pattern STRING, priority INT) USING DELTA")
    sql("INSERT INTO listed SELECT xxhash64('a'), 'manual'")
    sql("INSERT INTO paths VALUES ('a'),('b'),('c')")
    sql("INSERT INTO patterns VALUES ('^a',1), ('^b', 2), ('^manual',3)")
    val query = """WITH items AS (
        | SELECT k,uri FROM listed
        | UNION ALL
        | SELECT xxhash64(uri) AS k, uri FROM paths p
        | WHERE NOT EXISTS (SELECT 1 FROM listed l WHERE l.k=xxhash64(p.uri))
        |), ranked AS (
        | SELECT i.k,i.uri,p.priority,row_number() OVER (PARTITION BY i.k ORDER BY p.priority,i.uri) AS rn
        | FROM items i JOIN patterns p ON i.uri RLIKE p.pattern
        |)
        | SELECT k, uri, priority FROM ranked WHERE rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW matched_paths REFRESH POLICY INCREMENTAL STRICT AS $query")
    val name = spark.sessionState.sqlParser.parseTableIdentifier("matched_paths")
    MvCatalog.lookup(spark, name).get.properties.contains(ClockedCdf.Property) shouldBe true
    def check(): Unit = {
      refreshMv("matched_paths")
      assertMvCorrect("matched_paths", query)
    }
    sql("UPDATE patterns SET pattern='^c' WHERE priority=2")
    check()
    sql("DELETE FROM listed WHERE uri='manual'")
    check()
    sql("INSERT INTO patterns VALUES ('^a',0)")
    sql("UPDATE paths SET uri='x' WHERE uri='c'")
    check()
  }

  it("finds clock crossings of hidden timestamp extrema and repairs only the associated owners") {
    sql("CREATE TABLE a_times(t TIMESTAMP) USING DELTA")
    sql("CREATE TABLE b_times(t TIMESTAMP) USING DELTA")
    sql("INSERT INTO a_times VALUES (current_timestamp()-interval 1 hour),(current_timestamp()-interval 3 days)")
    sql("INSERT INTO b_times VALUES (NULL)")
    val query = """WITH tagged AS (
        | SELECT 'a' AS owner, t FROM a_times UNION ALL SELECT 'b' AS owner, t FROM b_times
        |), summaries AS (
        | SELECT owner, max(t) AS last_seen, min(t) AS first_seen FROM tagged GROUP BY owner
        |), flags AS (
        | SELECT owner, CASE WHEN greatest(first_seen,last_seen)
        | BETWEEN current_timestamp()-interval 12 hours AND current_timestamp()
        | THEN 'active' ELSE 'inactive' END AS status FROM summaries
        |)
        |SELECT owner, status, status='active' AS ready FROM flags""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW live_status REFRESH POLICY INCREMENTAL STRICT AS $query")
    def check(): Unit = {
      refreshMv("live_status")
      assertMvCorrect("live_status", atRefreshClock("live_status", query))
    }
    check()
    sql("INSERT INTO b_times VALUES (current_timestamp()-interval 1 hour)")
    check()
    sql("DELETE FROM a_times WHERE t > current_timestamp()-interval 2 days")
    check()
    val unsupported = query.replace("max(t)", "max(t + interval 1 hour)")
    CalendarKeyed.plan(
      spark,
      sql(unsupported).queryExecution.analyzed,
      Seq("default.a_times", "default.b_times"),
      java.time.Instant.now()
    ) shouldBe None
    checkNextDay("live_status", query, "timestamp_boundary_repair", days = 2)
  }

  it("reranks the full partition of a projected freshness flag across date boundaries") {
    sql("CREATE TABLE offers(region STRING, item INT, observed DATE, score INT) USING DELTA")
    sql("""INSERT INTO offers VALUES
          | ('a',1,current_date()-7,20),('a',2,current_date(),10),
          | ('b',3,NULL,4),('b',4,current_date()-9,6),(NULL,5,current_date()-7,3)""".stripMargin)
    val ranked = """WITH scored AS (
          | SELECT region, item, observed, score, datediff(current_date(),observed)>7 AS expired
          | FROM offers
          |), aliased AS (SELECT region AS area, observed AS stamp, item, score, expired FROM scored)
          |SELECT *, row_number() OVER(PARTITION BY area ORDER BY expired ASC NULLS LAST,score DESC,item,stamp) AS pos,
          | current_timestamp() AS refreshed
          |FROM aliased SORT BY area, pos""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW offer_rank REFRESH POLICY INCREMENTAL STRICT AS $ranked")
    def check(): Unit = {
      refreshMv("offer_rank")
      assertMvCorrect("offer_rank", atRefreshClock("offer_rank", ranked))
    }
    check()
    sql("UPDATE offers SET region='a' WHERE item=3")
    check()
    sql("DELETE FROM offers WHERE item=4")
    check()
    checkNextDay("offer_rank", ranked, "calendar_flag_repair")
    sql("SELECT item FROM offer_rank WHERE area='a' AND pos=1").head().getInt(0) shouldBe 2
  }

  it("updates projected ages even if the corresponding stale flag does not change") {
    sql("CREATE TABLE inventory(tenant STRING, seen DATE) USING DELTA")
    sql("INSERT INTO inventory VALUES ('a',current_date()-1),('b',current_date()-30),(NULL,NULL)")
    val q = """WITH latest AS (
      | SELECT *,row_number() OVER (PARTITION BY tenant ORDER BY seen DESC) AS rn FROM inventory)
      | SELECT tenant,seen,datediff(current_date(),seen) AS age,datediff(current_date(),seen)>30 AS expired,
      | current_timestamp() AS checked FROM latest WHERE rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW tenant_ages REFRESH POLICY INCREMENTAL STRICT AS $q")
    sql("INSERT INTO inventory VALUES ('a',current_date()),('c',current_date()-60)")
    refreshMv("tenant_ages")
    val next = checkNextDay("tenant_ages", q, "calendar_flag_repair").atZone(ZoneOffset.UTC).toLocalDate
    val seen = sql("SELECT max(seen) FROM inventory WHERE tenant='a'").head().getDate(0).toLocalDate
    // A day after the insert that saw 'a', or more if midnight passed before the next-day refresh started.
    val age = ChronoUnit.DAYS.between(seen, next).toInt
    sql("SELECT age FROM tenant_ages WHERE tenant='a'").head().getInt(0) shouldBe age
  }

  it("rejects a projected day flag with lost inputs, lost rows, or date-dependent partition identity") {
    sql("CREATE TABLE dated(k STRING, d DATE) USING DELTA")
    val flag = "SELECT k,d,d<current_date() AS old FROM dated"
    for (
      q <- Seq(
        s"SELECT k,old FROM ($flag)",
        "SELECT k,d,datediff(current_date(),d) age,cast(current_date() AS STRING) tag FROM dated",
        s"SELECT * FROM ($flag) WHERE NOT old",
        s"SELECT *, row_number() OVER(PARTITION BY old ORDER BY k) AS rn FROM ($flag)",
        s"SELECT k,d,old FROM ($flag) UNION ALL SELECT * FROM ($flag)"
      )
    ) {
      CalendarKeyed.plan(
        spark,
        sql(q).queryExecution.analyzed,
        Seq("default.dated"),
        java.time.Instant.now()
      ) shouldBe None
    }
  }

  it("advances a clock shared by the ranked input and the constant member of a union") {
    sql("CREATE TABLE histories(k STRING, revision BIGINT) USING DELTA")
    sql("INSERT INTO histories VALUES ('a',1),('a',2),('b',4)")
    val q = """WITH ranked AS (
        | SELECT k,revision,row_number() OVER(PARTITION BY k ORDER BY revision DESC) pos FROM histories)
        | SELECT k,revision,current_timestamp() AS stamp FROM ranked WHERE pos=1
        | UNION ALL SELECT 'unknown',cast(NULL AS INT),current_timestamp()""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW history_dim REFRESH POLICY INCREMENTAL STRICT AS $q")
    sql("DELETE FROM histories WHERE revision=2")
    refreshMv("history_dim")
    checkNextDay("history_dim", q, "keyed_clock_repair")
    val missing = q.replace("INT),current_timestamp()", "INT),cast(NULL AS TIMESTAMP)")
    CalendarKeyed.plan(
      spark,
      sql(missing).queryExecution.analyzed,
      Seq("default.histories"),
      java.time.Instant.now()
    ) shouldBe None
  }

  it("repairs all metric branches when a key enters or leaves the driving set") {
    sql("CREATE TABLE duration(k DATE, seconds INT) USING DELTA")
    sql("CREATE TABLE requests(k DATE, id INT) USING DELTA")
    sql("INSERT INTO duration VALUES (current_date(),1),(current_date(),3),(current_date()-2,7),(NULL,13)")
    sql("INSERT INTO requests VALUES (current_date(),1),(current_date()-1,2),(NULL,8)")
    val query = """WITH d AS (SELECT k, percentile(seconds,0.5) med FROM duration GROUP BY k),
      | r AS (SELECT k, count(*) n FROM requests GROUP BY k),
      | days AS (SELECT k FROM d UNION SELECT k FROM r)
      | SELECT days.k, d.med, r.n FROM days LEFT JOIN d ON days.k=d.k LEFT JOIN r ON days.k=r.k""".stripMargin
    val plan = sql(query).queryExecution.analyzed
    ClockedCdf
      .prepare(spark, query, plan, Seq("default.duration", "default.requests"))
      .get
      .plan
      .reason shouldBe "scoped_group_repair"
    sql(s"CREATE MATERIALIZED VIEW metric_days REFRESH POLICY INCREMENTAL STRICT AS $query")
    def check(): Unit = {
      refreshMv("metric_days")
      assertMvCorrect("metric_days", query)
    }
    sql("UPDATE duration SET k = current_date()-1 WHERE seconds=1")
    sql("INSERT INTO requests VALUES (current_date()-3,5),(current_date()-3,5)")
    check()
    sql("DELETE FROM requests WHERE id IN (2,5,8)")
    sql("DELETE FROM duration WHERE seconds IN (3,7,13)")
    check()
  }

  it("propagates signed group changes through a full outer join and a constant parameter row") {
    sql("CREATE TABLE expected_keys(k STRING, id INT) USING DELTA")
    sql("CREATE TABLE observed_keys(k STRING, id INT) USING DELTA")
    sql("INSERT INTO expected_keys VALUES ('a',1),('a',1),('b',2),(NULL,4),('z',3)")
    sql("INSERT INTO observed_keys VALUES ('a',1),('c',1),(NULL,4),('z',3)")
    val coverage = """WITH l AS (SELECT k, id, count(*) n FROM expected_keys GROUP BY k, id),
      | r AS (SELECT k, id, count(*) m FROM observed_keys GROUP BY k, id)
      | SELECT coalesce(l.k,r.k) k, coalesce(l.id,r.id) id, l.n, r.m
      | FROM l FULL OUTER JOIN r ON l.k=r.k AND l.id=r.id""".stripMargin
    val summary = """WITH counts AS (SELECT k, sum(m) m FROM coverage GROUP BY k),
      | totals AS (SELECT k, count(*) n FROM expected_keys GROUP BY k),
      | params AS (SELECT 10 factor)
      | SELECT t.k, n * p.factor AS expected, c.m FROM totals t
      | LEFT JOIN counts c ON t.k=c.k CROSS JOIN params p""".stripMargin
    val models = Seq("coverage" -> coverage, "coverage_rollup" -> summary)
    models.foreach { case (name, query) =>
      sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS $query")
      val id = spark.sessionState.sqlParser.parseTableIdentifier(name)
      MvCatalog.lookup(spark, id).get.properties.contains(ClockedCdf.Property) shouldBe true
    }
    val version = mvDataVersion("coverage")
    def check(): Unit = models.foreach { case (name, query) =>
      refreshMv(name)
      assertMvCorrect(name, query)
    }
    sql("DELETE FROM observed_keys WHERE k='a'")
    sql("UPDATE expected_keys SET k='c', id=1 WHERE k='b'")
    check()
    sql("UPDATE observed_keys SET k='a' WHERE k IS NULL")
    sql("INSERT INTO observed_keys VALUES ('a',1),('a',1)")
    check()
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation("coverage"))
      .where("k = 'z'")
      .count() shouldBe 0L

    // Include a NULL key and duplicate changes. Every stored group is affected now.
    sql("INSERT INTO expected_keys SELECT k, id + 100 FROM expected_keys")
    check()
  }

  it("does not certify a CREATE that normalizes an empty string partition key") {
    sql("CREATE TABLE ckp_anchors(k STRING, d DATE) USING DELTA")
    sql("CREATE TABLE ckp_hits(k STRING, d DATE) USING DELTA")
    sql("INSERT INTO ckp_anchors VALUES ('', DATE'2026-01-03'), ('b', DATE'2026-01-04')")
    sql("INSERT INTO ckp_hits VALUES ('b', DATE'2026-01-04')")
    val view = "ckp_counts"
    val query = """WITH spans AS (SELECT k, d AS hi, date_sub(d,2) AS lo FROM ckp_anchors),
                  | counts AS (SELECT s.k, s.hi, count(h.d) AS n FROM spans s
                  | LEFT JOIN ckp_hits h ON s.k=h.k AND s.hi>=h.d AND s.lo<=h.d GROUP BY s.k,s.hi)
                  | SELECT k, hi, n FROM counts""".stripMargin
    sql(
      s"CREATE MATERIALIZED VIEW $view USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') PARTITIONED BY (k) REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    val id   = spark.sessionState.sqlParser.parseTableIdentifier(view)
    val meta = MvCatalog.lookup(spark, id).get
    meta.properties.contains(ClockedCdf.Property) shouldBe true
    sql(s"SELECT * FROM ($query) WHERE k = ''").count() shouldBe 1L
    sql(s"SELECT * FROM delta.`${meta.location}` WHERE k IS NULL").count() shouldBe 1L

    sql("UPDATE ckp_hits SET d = DATE'2026-01-01' WHERE k = 'b'")
    ExactTextCdf.forgetProofsForTesting()
    val error = intercept[org.apache.spark.sql.AnalysisException](refreshMv(view))
    error.getMessage should include("its historical CDF text cut does not hold")
    mvDataVersion(view) shouldBe 0L
    meta.properties.contains(ExactTextCdf.ClockedGroupRowsProperty) shouldBe false
  }

  it("does not certify a CREATE that truncates nested timestamp values") {
    sql("CREATE TABLE ckt_anchors(k STRING, d DATE) USING DELTA")
    sql("CREATE TABLE ckt_hits(k STRING, d DATE) USING DELTA")
    sql("INSERT INTO ckt_anchors VALUES ('a', DATE'2026-01-03'), ('b', DATE'2026-01-04')")
    sql("INSERT INTO ckt_hits VALUES ('b', DATE'2026-01-04')")
    val view = "ckt_counts"
    val query = """WITH spans AS (SELECT k, d AS hi, date_sub(d,2) AS lo FROM ckt_anchors),
                  | counts AS (SELECT s.k, s.hi, count(h.d) AS n FROM spans s
                  | LEFT JOIN ckt_hits h ON s.k=h.k AND s.hi>=h.d AND s.lo<=h.d GROUP BY s.k,s.hi)
                  | SELECT k, hi, n,
                  | named_struct('t', CAST(hi AS TIMESTAMP) + INTERVAL 123 MICROSECONDS) AS stamp
                  | FROM counts""".stripMargin
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.parquet.outputTimestampType" -> "TIMESTAMP_MILLIS")) {
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
      val id   = spark.sessionState.sqlParser.parseTableIdentifier(view)
      val meta = MvCatalog.lookup(spark, id).get
      meta.properties.contains(ClockedCdf.Property) shouldBe true
      sql(s"SELECT * FROM ($query) WHERE unix_micros(stamp.t) % 1000 = 123").count() shouldBe 2L
      sql(s"SELECT * FROM delta.`${meta.location}` WHERE unix_micros(stamp.t) % 1000 = 0").count() shouldBe 2L

      sql("UPDATE ckt_hits SET d = DATE'2026-01-01' WHERE k = 'b'")
      ExactTextCdf.forgetProofsForTesting()
      val error = intercept[org.apache.spark.sql.AnalysisException](refreshMv(view))
      error.getMessage should include("its historical CDF text cut does not hold")
      mvDataVersion(view) shouldBe 0L
      meta.properties.contains(ExactTextCdf.ClockedGroupRowsProperty) shouldBe false
    }
  }

  it("repairs grouped time intervals when a match moves or disappears") {
    sql("CREATE TABLE anchors(k STRING, d DATE) USING DELTA")
    sql("CREATE TABLE hits(k STRING, d DATE) USING DELTA")
    sql("INSERT INTO anchors VALUES ('a',DATE'2026-01-03'),('a',DATE'2026-01-05'),('b',DATE'2026-01-04'),(NULL,NULL)")
    sql("INSERT INTO hits VALUES ('a',DATE'2026-01-03'),('a',DATE'2026-01-03')")
    val q = """WITH spans AS (SELECT k, d AS hi, date_sub(d,2) AS lo FROM anchors),
      | counts AS (SELECT s.k, s.hi, count(h.d) AS n FROM spans s
      | LEFT JOIN hits h ON s.k=h.k AND s.hi>=h.d AND s.lo<=h.d GROUP BY s.k,s.hi)
      | SELECT k, hi, n FROM counts""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW interval_counts REFRESH POLICY INCREMENTAL STRICT AS $q")
    val id   = spark.sessionState.sqlParser.parseTableIdentifier("interval_counts")
    val meta = MvCatalog.lookup(spark, id).get
    meta.properties.contains(ClockedCdf.Property) shouldBe true
    meta.properties(ExactTextCdf.ClockedGroupRowsProperty) should startWith("create:")
    def proofs = RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("interval_counts") && r.stepName == "stored_rows_proof")
    def coldRestart(): Unit = {
      val catalog = spark.sharedState.externalCatalog
      val tables  = catalog.listDatabases().flatMap(db => catalog.listTables(db).map(catalog.getTable(db, _)))
      ExactTextCdf.forgetProofsForTesting()
      restartSpark(extraSparkConf)
      tables.foreach(spark.sessionState.catalog.createTable(_, ignoreIfExists = true, validateLocation = false))
    }
    def check(): Unit = {
      refreshMv("interval_counts")
      assertMvCorrect("interval_counts", q)
    }
    val beforeForeign = mvDataVersion("interval_counts")
    spark
      .newSession()
      .sql(s"ALTER TABLE delta.`${meta.location}` SET TBLPROPERTIES ('test_note' = 'foreign commit')")
      .collect()
    mvDataVersion("interval_counts") shouldBe beforeForeign + 1L
    coldRestart()
    val before = proofs
    sql("UPDATE hits SET k='b' WHERE k='a'")
    check()
    proofs shouldBe before + 1
    MvCatalog.lookup(spark, id).get.properties.contains(ExactTextCdf.ClockedGroupRowsProperty) shouldBe true
    coldRestart()
    sql("INSERT INTO anchors VALUES ('c',DATE'2026-01-07')")
    sql("INSERT INTO hits VALUES ('c',DATE'2026-01-06')")
    check()
    proofs shouldBe before + 1
    coldRestart()
    sql("UPDATE hits SET d=DATE'2026-01-01' WHERE k='b'")
    check()
    proofs shouldBe before + 1
    sql("DELETE FROM anchors WHERE k='a'")
    sql("DELETE FROM hits")
    check()
    val unkeyed = q.replace("s.k=h.k AND ", "")
    CalendarKeyed.static(
      spark,
      sql(unkeyed).queryExecution.analyzed,
      meta.sourceTables,
      java.time.Instant.now()
    ) shouldBe None
  }

  it("repairs neighboring grouped intervals and rejects keys that split a window partition") {
    sql("CREATE TABLE ticks(k STRING, t INT) USING DELTA")
    sql("CREATE TABLE frontiers(k STRING, t INT) USING DELTA")
    sql("INSERT INTO ticks VALUES ('a',1),('a',5),('b',1),('b',3),(NULL,1),(NULL,9)")
    sql("INSERT INTO frontiers VALUES ('a',8),('b',5),(NULL,10)")
    val query = """WITH counts AS (SELECT k, t, count(*) n FROM ticks GROUP BY k, t),
      | spans AS (SELECT *, lead(t) OVER (PARTITION BY k ORDER BY t) AS next_t FROM counts),
      | params AS (SELECT 20 end_t)
      | SELECT s.k, s.t, s.n, coalesce(s.next_t, h.t, p.end_t) AS until_t
      | FROM spans s CROSS JOIN params p LEFT JOIN frontiers h ON s.k <=> h.k""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW spans_mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("spans_mv")).get
    meta.properties.contains(ClockedCdf.Property) shouldBe true
    val global = sql(query.replace("PARTITION BY k ORDER BY t", "ORDER BY t, k"))
    CalendarKeyed.static(
      spark,
      global.queryExecution.analyzed,
      meta.sourceTables,
      java.time.Instant.now()
    ) shouldBe None

    def check(): Unit = {
      refreshMv("spans_mv")
      assertMvCorrect("spans_mv", query)
    }
    sql("INSERT INTO ticks VALUES ('a',3),('a',3),(NULL,4)")
    sql("INSERT INTO frontiers VALUES ('b',6)")
    check()
    sql("UPDATE ticks SET k='b' WHERE k='a' AND t=3")
    sql("UPDATE frontiers SET t=12 WHERE k IS NULL")
    check()
    sql("DELETE FROM ticks WHERE k='b' OR t=4")
    check()
  }

  it("widens a running grid to every literal group when the global calendar changes") {
    sql("CREATE TABLE red_events(d INT, v INT) USING DELTA")
    sql("CREATE TABLE blue_events(d INT, v INT) USING DELTA")
    sql("INSERT INTO red_events VALUES (4,1),(4,1)")
    sql("INSERT INTO blue_events VALUES (5,3)")
    val q = """WITH entries AS (
      | SELECT 'red' k,d,v FROM red_events UNION ALL SELECT 'blue' k,d,v FROM blue_events
      |), tags AS (
      | SELECT 'red' k UNION ALL SELECT 'blue' k UNION ALL SELECT 'missing' k
      |), params AS (SELECT 7 AS last_day), bounds AS (
      | SELECT coalesce(min(d),(SELECT last_day FROM params)) AS first_day
      | FROM entries WHERE d <= (SELECT last_day FROM params)
      |), days AS (
      | SELECT d FROM bounds CROSS JOIN params LATERAL VIEW explode(sequence(first_day,last_day)) t AS d
      |), totals AS (
      | SELECT k,d,sum(v) AS amount FROM entries GROUP BY GROUPING SETS ((k,d),(k))
      |)
      | SELECT t.k,c.d,sum(coalesce(a.amount,0)) OVER (
      | PARTITION BY t.k ORDER BY c.d,a.amount ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS n,
      | current_timestamp() AS refreshed FROM tags t CROSS JOIN days c
      | LEFT JOIN totals a ON t.k=a.k AND c.d=a.d""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW running_grid REFRESH POLICY INCREMENTAL STRICT AS $q")
    val id = spark.sessionState.sqlParser.parseTableIdentifier("running_grid")
    def check(dml: String): Unit = {
      sql(dml)
      refreshMv("running_grid")
      val meta     = MvCatalog.lookup(spark, id).get
      val analyzed = sql(q).queryExecution.analyzed
      ClockedCdf.prepare(spark, q, analyzed, meta.sourceTables).get.plan.reason shouldBe "calendar_grid_repair"
      assertMvCorrect("running_grid", atRefreshClock("running_grid", q))
    }
    check("INSERT INTO red_events VALUES (6,2)")
    // Both sources changed, but 'missing' has no source. A coverage test
    // based only on the list of changed sources would miss its new days.
    sql("INSERT INTO red_events VALUES (5,8)")
    check("INSERT INTO blue_events VALUES (2,7)")
    check("DELETE FROM blue_events WHERE d = 2")
    check("DELETE FROM red_events")
    check("DELETE FROM blue_events")
    // The grid repair refuses this grouping; only the exact clock-window recompute takes it.
    val unsafe = q.replace("((k,d),(k))", "((k,d),(d))")
    ClockedCdf
      .prepare(
        spark,
        unsafe,
        sql(unsafe).queryExecution.analyzed,
        MvCatalog.lookup(spark, id).get.sourceTables
      )
      .map(_.plan.reason) shouldBe Some(ClockWindow.Reason)
  }

  it("keeps duplicate and missing lookup rows when repairing conditional ages") {
    sql("CREATE TABLE findings(id INT, image INT, active BOOLEAN, started DATE) USING DELTA")
    sql("CREATE TABLE images(k INT, owner STRING, revision INT) USING DELTA")
    sql("INSERT INTO findings VALUES (1,7,true,current_date()-3),(2,8,false,NULL),(3,NULL,true,current_date())")
    sql("INSERT INTO images VALUES (7,'a',1),(7,'a',2),(7,'a',3)")
    val query = """SELECT f.id, f.active, i.owner,
                  | CASE WHEN f.active THEN datediff(current_date(), f.started) END AS age
                  | FROM findings f LEFT JOIN images i ON f.image=i.k""".stripMargin
    val sameDay = Instant.now()
    EvaluationClock.withFixedClock(sameDay) {
      sql(s"CREATE MATERIALIZED VIEW finding_age REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
    def check(): Unit = {
      EvaluationClock.withFixedClock(sameDay)(refreshMv("finding_age"))
      assertMvCorrect("finding_age", atRefreshClock("finding_age", query))
    }
    val name    = "finding_age"
    val path    = mvDataLocation(name)
    val version = mvDataVersion(name)
    val log     = DeltaLog.forTable(spark, new Path(path))
    val tableId = log.update().metadata.id
    sql("DELETE FROM images WHERE revision=3")
    sql("INSERT INTO images VALUES (8,'b',1),(7,'c',1),(7,'c',2)")
    check()
    mvDataVersion(name) shouldBe version + 1L
    log.update().metadata.id shouldBe tableId
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1L)
      .load(path)
      .select("_change_type", "id", "owner")
      .collect()
      .toSeq should contain theSameElementsAs Seq(
      Row("delete", 1, "a"),
      Row("delete", 2, null),
      Row("insert", 1, "c"),
      Row("insert", 1, "c"),
      Row("insert", 2, "b")
    )
    sql("DELETE FROM images WHERE k=7")
    sql("UPDATE findings SET active=true,started=current_date()-2 WHERE id=2")
    check()
    checkNextDay("finding_age", query, "calendar_flag_repair")
  }

  it("repairs conditional ages on the same day, across midnight, and when rows open or close") {
    sql("CREATE TABLE work_items(id INT, active BOOLEAN, started TIMESTAMP) USING DELTA")
    sql("""INSERT INTO work_items VALUES (1,true,timestamp'2020-01-02 01:00:00'),
          |(2,false,timestamp'2020-01-01 02:00:00'),(3,NULL,timestamp'2020-01-01 03:00:00')""".stripMargin)
    val query = """SELECT id, active,
                  | CASE WHEN active THEN datediff(current_date(), cast(started as date)) END AS days,
                  | CASE WHEN active THEN unix_micros(current_timestamp())-unix_micros(started) END AS elapsed
                  | FROM work_items""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW live_age REFRESH POLICY INCREMENTAL STRICT AS $query")
    val id = spark.sessionState.sqlParser.parseTableIdentifier("live_age")
    def check(): Unit = {
      refreshMv("live_age")
      assertMvCorrect("live_age", atRefreshClock("live_age", query))
    }
    check()
    sql("UPDATE work_items SET active = (id != 1)")
    check()
    checkNextDay("live_age", query, "calendar_flag_repair")
    val sources = MvCatalog.lookup(spark, id).get.sourceTables
    def reject(s: String): Unit =
      CalendarKeyed.plan(spark, sql(s).queryExecution.analyzed, sources, java.time.Instant.now()) shouldBe None
    reject(query.replace("id, active,", "id,"))
    reject(query + " WHERE started < current_timestamp()")
    reject(query.replace("WHEN active", "WHEN started < current_timestamp()"))
    reject(query.replace("WHEN active", "WHEN active AND current_date() >= cast(started as date)"))
  }

  it("ignores binary display changes for text hashes and encoded window ordering only") {
    sql("CREATE TABLE hashed_history(k STRING, rev INT, observed DATE) USING DELTA")
    sql("INSERT INTO hashed_history VALUES ('a',1,current_date()),('b',2,current_date())")
    val query = """WITH ranked AS (
      | SELECT k, rev, row_number() OVER (PARTITION BY k ORDER BY rev DESC, md5(k), encode(k, 'UTF-8')) AS r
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
      assertMvCorrect("hashed_result", atRefreshClock("hashed_result", query))
      // A separate aggregate window can sit between the ordered row
      // number and the input Project that computes the encoded sort key.
      val stacked = query.replace("rev, row_number()", "rev, max(rev) OVER (PARTITION BY k) AS hi, row_number()")
      FullSourceSnapshot.usesBinary(sql(stacked).queryExecution.analyzed) shouldBe false
      FullSourceSnapshot.usesBinary(
        sql(stacked.replace("md5(k) AS id", "cast(encode(k, 'UTF-8') AS STRING) AS id")).queryExecution.analyzed
      ) shouldBe true
      FullSourceSnapshot.usesBinary(sql("SELECT md5(cast(X'FF' AS STRING))").queryExecution.analyzed) shouldBe true
      FullSourceSnapshot.usesBinary(sql("SELECT md5(X'FF')").queryExecution.analyzed) shouldBe true
      FullSourceSnapshot.usesBinary(
        sql("SELECT encode(k, 'UTF-8') FROM hashed_history").queryExecution.analyzed
      ) shouldBe true
      FullSourceSnapshot.usesBinary(
        sql(query.replace("encode(k,", "encode(cast(X'01' AS STRING),")).queryExecution.analyzed
      ) shouldBe true
      FullSourceSnapshot.usesBinary(
        sql(query.replace("md5(k) AS id", "cast(encode(k, 'UTF-8') AS STRING) AS id")).queryExecution.analyzed
      ) shouldBe true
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
    assertMvCorrect("history_intervals", atRefreshClock("history_intervals", q))
    sql("DELETE FROM history WHERE stamp=3")
    refreshMv("history_intervals")
    assertMvCorrect("history_intervals", atRefreshClock("history_intervals", q))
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
    val id      = spark.sessionState.sqlParser.parseTableIdentifier("timed_view")
    val initial = MvCatalog.lookup(spark, id).get
    val program = ClockedCdf
      .prepare(spark, initial.querySql, sql(initial.querySql).queryExecution.analyzed, initial.sourceTables)
      .get
    val schemas = initial.sourceTables.map(n => n -> spark.table(n).schema).toMap
    val invalid = initial.copy(properties = initial.properties - CdfCreateSnapshots.Property)
    val error = intercept[IllegalArgumentException] {
      program.refresh(spark, invalid, schemas, Nil, Map.empty, insertOnly = false)
    }
    error.getMessage should include("recorded Delta identity")
    def countStep(name: String): Int =
      RefreshProfileCatalog.scanAll(spark).count(row => row.viewName.endsWith("timed_view") && row.stepName == name)
    def check(clockOnly: Boolean): Unit = {
      val start  = mvDataVersion("timed_view")
      val before = countStep("clocked_slice_carry")
      val files  = countStep("clock_file_replacement")
      refreshMv("timed_view")
      (countStep("clocked_slice_carry") - before) shouldBe (if (clockOnly) 0 else 1)
      if (!clockOnly && spark.version.startsWith("4.")) countStep("clock_file_replacement") shouldBe files + 1
      val meta = MvCatalog.lookup(spark, id).get
      mvDataVersion("timed_view") shouldBe start + 1
      meta.properties.contains(ForwardedClock.Property) shouldBe clockOnly
      assertMvCorrect("timed_view", atRefreshClock("timed_view", q))
      refreshMv("timed_child")
      assertMvCorrect("timed_child", child)
    }
    check(clockOnly = true)
    sql("INSERT INTO timed_items VALUES ('a',array(7,8),4), (NULL,array(5),5)")
    check(clockOnly = false)
    // A changed source can yield no keys after EXPLODE. The timestamp
    // must still advance on every previous row, in the same Delta commit.
    sql("INSERT INTO timed_items VALUES ('unseen', array(), 6)")
    check(clockOnly = false)
    sql("DELETE FROM timed_items WHERE n=4")
    check(clockOnly = false)
    check(clockOnly = true)
    // Exceed the raw collection budget with one repeated group and a
    // second group beyond it. The bounded repair must still cover both.
    sql(
      "INSERT INTO timed_items SELECT IF(id=131073,'tail','head'),array(6),CAST(id AS INT) FROM range(131074)"
    )
    check(clockOnly = false)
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
    def check(): Unit = {
      refreshMv("live_rollups")
      assertMvCorrect("live_rollups", atRefreshClock("live_rollups", q))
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
    assertMvCorrect("priced", atRefreshClock("priced", q))
    sql("UPDATE sales SET id=11 WHERE id=1")
    sql("DELETE FROM prices WHERE lower(code)='a'")
    refreshMv("priced")
    assertMvCorrect("priced", atRefreshClock("priced", q))
    checkNextDay("priced", q)
    val unsafe = q.replace("s.d BETWEEN", "date_add(DATE'2020-01-01',coalesce(p.p,0)) BETWEEN")
    CalendarKeyed.plan(
      spark,
      sql(unsafe).queryExecution.analyzed,
      Seq("default.sales", "default.prices"),
      java.time.Instant.now()
    ) shouldBe None
  }

  it("writes only new or expired days and skips changes inside the same calendar") {
    val source = "span_events"
    val mv     = "span_dates"
    sql(s"CREATE TABLE $source (k INT, alternate INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (NULL,NULL),(-1,NULL),(NULL,0)")
    val q = s"""WITH days AS (SELECT k FROM $source UNION SELECT alternate FROM $source),
      | bounds AS (SELECT min(k) lo, max(k) hi FROM days WHERE k IS NOT NULL),
      | calendar AS (SELECT explode(sequence(
      |   date_add(current_date(),least(-2,lo)),
      |   date_add(current_date(),greatest(0,hi)), INTERVAL 1 DAY)) d FROM bounds)
      | SELECT d, year(d) y, dayofweek(d) w FROM calendar""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $q")
    assertMvCorrect(mv, atRefreshClock(mv, q))
    def days(): Set[LocalDate] = spark.table(mv).collect().map(_.getDate(0).toLocalDate).toSet
    // A refresh deletes the days that leave the calendar, inserts the days that enter it and commits nothing when
    // neither happens. Both calendars are the view's checked rows around the refresh, so a refresh on a later day
    // than the previous one also writes the days that turned, and only those.
    def refresh(dml: String): Unit = {
      val (version, before) = (mvDataVersion(mv), days())
      sql(dml)
      refreshMv(mv)
      assertMvCorrect(mv, atRefreshClock(mv, q))
      val after   = days()
      val changes = (before -- after).toSeq.map("delete" -> _) ++ (after -- before).toSeq.map("insert" -> _)
      if (changes.isEmpty) mvDataVersion(mv) shouldBe version
      else
        spark.read
          .format("delta")
          .option("readChangeFeed", "true")
          .option("startingVersion", version + 1)
          .load(mvDataLocation(mv))
          .collect()
          .map(r => r.getAs[String]("_change_type") -> r.getAs[java.sql.Date]("d").toLocalDate)
          .toSeq should contain theSameElementsAs changes
    }
    refresh(s"INSERT INTO $source VALUES (0,NULL),(-2,-2)")
    refresh(s"INSERT INTO $source VALUES (-4,NULL),(NULL,2)")
    refresh(s"DELETE FROM $source WHERE k < -2 OR alternate > 0")
    checkNextDay(mv, q, "calendar_span_repair")
  }

  it("rejects strided calendars and outputs that depend on the bounds or the clock") {
    val t = "calendar_limits"
    sql(s"CREATE TABLE $t (d DATE) USING DELTA")
    val q = s"""WITH bounds AS (SELECT min(d) lo, max(d) hi FROM $t),
    | days AS (SELECT explode(sequence(lo, greatest(hi,current_date()), INTERVAL 1 DAY)) AS day FROM bounds)
    | SELECT day FROM days""".stripMargin
    def plan(sqlText: String) = CalendarSpan.plan(spark, sql(sqlText).queryExecution.analyzed, java.time.Instant.now())
    plan(q).isDefined shouldBe true
    plan(q.replace("1 DAY", "2 DAYS")) shouldBe None
    plan(q.replace("SELECT explode", "SELECT lo, explode").replace("SELECT day", "SELECT day, lo")) shouldBe None
    plan(q.replace("SELECT day", "SELECT day,current_date()")) shouldBe None
    plan(q.replace("SELECT day", "SELECT day,rand()")) shouldBe None
    plan(q.replace("explode(", "explode_outer(")) shouldBe None
  }

  it("renumbers grouped rows and updates clock labels from retained values without changing group membership") {
    sql("CREATE TABLE released(team STRING, env INT, at_ts TIMESTAMP) USING DELTA")
    sql("""INSERT INTO released VALUES ('b', 1, TIMESTAMP '2024-06-11 13:15:00'),
      | ('a', 2, TIMESTAMP '2024-02-01 01:01:00'),('b', 1, TIMESTAMP '2024-02-02 00:01:00')""".stripMargin)
    val grouped = """SELECT team,env,max(at_ts) AS last_ts FROM released GROUP BY team,env"""
    val ranked = """SELECT row_number() OVER (ORDER BY team, env) AS seq, team, env,
      | last_ts, days, days > 1 AS stale, current_timestamp() AS checked
      | FROM labeled""".stripMargin
    val q = s"""WITH grouped AS ($grouped), labeled AS (
      | SELECT *, datediff(current_date(),CAST(last_ts AS DATE)) AS days FROM grouped)
      | $ranked""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW last_release REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv("last_release")
      assertMvCorrect("last_release", atRefreshClock("last_release", q))
    }
    sql("INSERT INTO released VALUES ('a', 1, timestamp '2024-06-11 00:00:00'), (null, 1, null)")
    check()
    sql("UPDATE released SET team='c' WHERE team='a' AND env=2")
    check()
    sql("DELETE FROM released WHERE team IS NULL OR at_ts > timestamp '2024-05-01 00:00:00'")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(r => r.viewName.endsWith("last_release") && r.stepName == "ordinal_scope_keys") shouldBe true
    checkNextDay("last_release", q, "ordinal_suffix_repair")

    Seq(
      q.replace(" last_ts, days,", " days,"),
      q.replace("team, env) AS seq", "days, team, env) AS seq"),
      q + " WHERE days > 10"
    ).foreach { unsafe =>
      val plan = sql(unsafe).queryExecution.analyzed
      CalendarKeyed.plan(spark, plan, Seq("default.released"), java.time.Instant.now()) shouldBe None
    }
  }

  it("uses visible lookup keys from ranked groups without losing new or moved owners") {
    sql("CREATE TABLE release_history(team STRING, region INT, revision INT) USING DELTA")
    sql("CREATE TABLE release_labels(region INT, label STRING) USING DELTA")
    sql("INSERT INTO release_history VALUES ('a',1,1),('a',1,2),('b',2,1),('c',NULL,2)")
    sql("INSERT INTO release_labels VALUES (1,'west'), (NULL,'unassigned')")
    val q = """WITH history AS (
      | SELECT team,region,revision,lag(revision) OVER (PARTITION BY team ORDER BY revision,region) AS prior_revision
      | FROM release_history), grouped AS (
      | SELECT team,region,max(revision) AS latest, min(prior_revision) AS first_seen
      | FROM history GROUP BY team,region)
      | SELECT row_number() OVER (ORDER BY team, g.region, l.label) AS pos, g.team, g.region AS zone,
      |        g.latest,g.first_seen,l.label,current_timestamp() AS checked
      | FROM grouped g LEFT JOIN release_labels l ON g.region <=> l.region""".stripMargin
    val view = "ranked_release_labels"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv(view)
      assertMvCorrect(view, atRefreshClock(view, q))
    }
    sql("INSERT INTO release_labels VALUES (2,'east')")
    check()
    sql("UPDATE release_history SET region=2 WHERE team='a' AND revision=2")
    sql("INSERT INTO release_history VALUES ('d',2,1)")
    sql("UPDATE release_labels SET label='new' WHERE region=2 OR region IS NULL")
    check()
    sql("DELETE FROM release_labels WHERE region=2")
    sql("DELETE FROM release_history WHERE team='b'")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(view) && r.stepName == "ordinal_retained_lookup") shouldBe 3
  }

  it("repairs a ranked calendar spine after changes to grouped facts, lookup rows and the day") {
    sql("CREATE TABLE days(day DATE) USING DELTA")
    sql("INSERT INTO days VALUES (current_date()-1), (current_date()), (current_date()+1)")
    sql("CREATE TABLE codes(state INT) USING DELTA")
    sql("INSERT INTO codes VALUES (1), (2), (NULL)")
    sql("CREATE TABLE labels(state INT, label STRING) USING DELTA")
    sql("INSERT INTO labels VALUES (1,'active')")
    sql("CREATE TABLE events(day DATE, state INT, duration INT) USING DELTA")
    sql("""INSERT INTO events VALUES (current_date(),1,4), (current_date(),1,4),
            | (current_date()+1,1,6), (current_date()-1,NULL,5)""".stripMargin)
    val query = """WITH spine AS (
                    | SELECT day, state FROM days CROSS JOIN codes WHERE day >= current_date()-1
                    |), actual AS (
                    | SELECT day, state, COUNT(*) n, AVG(duration) avg_duration
                    | FROM events WHERE duration IS NOT NULL GROUP BY day, state
                    |), joined AS (
                    | SELECT s.day, s.state, coalesce(a.n,0) n, a.avg_duration FROM spine s
                    | LEFT JOIN actual a ON s.day=a.day AND s.state=a.state
                    |)
                    |SELECT row_number() OVER (ORDER BY j.day, j.state) AS pos,
                    | j.day,j.state,j.n,j.avg_duration,l.label
                    | FROM joined j LEFT JOIN labels l ON j.state=l.state""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW daily_cells REFRESH POLICY INCREMENTAL AS $query")
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("daily_cells")).get
    def recognized(q: String) = RankedAggregateSpine
      .plan(spark, sql(q).queryExecution.analyzed, meta.sourceTables, java.time.Instant.now())
      .isDefined
    recognized(query) shouldBe true
    recognized(query.replace(" AND s.state=a.state", "")) shouldBe false
    recognized(query.replace("j.avg_duration,l.label", "j.avg_duration,length(l.label)+j.n AS mixed")) shouldBe false
    recognized(query.replace("duration IS NOT NULL", "day <= current_date()")) shouldBe false
    def check(): Unit = {
      refreshMv("daily_cells")
      assertMvCorrect("daily_cells", atRefreshClock("daily_cells", query))
    }
    sql("UPDATE events SET state=2 WHERE day=current_date()")
    check()
    sql("DELETE FROM events WHERE duration=6")
    sql("UPDATE labels SET label='new' WHERE state=1")
    check()
    sql("DELETE FROM codes WHERE state=1")
    check()
    // Force a collision with every cell. An unchanged day's measures must
    // survive widening the repair beyond the expired day.
    checkNextDay("daily_cells", query, "ranked_aggregate_spine", keyPredicate = _ => Some("true"))
  }

  it("uses only a necessary entity input to skip an empty history across clock ticks") {
    sql("CREATE TABLE policy_dates(day INT) USING DELTA")
    sql("CREATE TABLE policies(subject STRING) USING DELTA")
    sql("CREATE TABLE overrides(subject STRING) USING DELTA")
    val q = """WITH ticks AS (
      | SELECT day, to_date(cast(day AS STRING),'yyyyMMdd') AS d,
      |  CASE WHEN day=MAX(day) OVER () THEN current_timestamp() ELSE timestamp '2020-01-01' END AS checked
      | FROM policy_dates
      |), subjects AS (SELECT * FROM policies)
      |SELECT subject,d,year(checked) AS y,
      | rank() OVER (PARTITION BY subject,day ORDER BY d) AS r
      |FROM subjects CROSS JOIN ticks""".stripMargin
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE MATERIALIZED VIEW history0 $policy AS $q")
    val union = q.replace("FROM policies)", "FROM policies UNION ALL SELECT * FROM overrides)")
    val multi = CalendarHistory
      .plan(
        spark,
        sql(union).queryExecution.analyzed,
        Seq("default.policy_dates", "default.policies", "default.overrides"),
        java.time.Instant.now()
      )
      .get
    multi.drivingTable shouldBe None
    def check(change: String): Unit = {
      sql(change)
      refreshMv("history0")
      assertMvCorrect("history0", atRefreshClock("history0", q))
    }
    def skips = RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("history0") && r.stepName == "clocked_empty_driver")
    val initial = mvDataVersion("history0")
    check("INSERT INTO policy_dates VALUES (20200101)")
    if (spark.version.startsWith("4.")) {
      skips shouldBe 1
      mvDataVersion("history0") shouldBe initial
    }
    val before = skips
    check("INSERT INTO policies VALUES ('one'),(NULL)")
    check("DELETE FROM policies")
    skips shouldBe before
  }

  it("shares only a bounded fixed-width calendar with a repeated global extremum") {
    import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, WithCTE}
    import org.apache.spark.sql.openivm.StreamingDatasetAccess

    val calendar = "SELECT day, max(day) OVER () AS last FROM VALUES (1), (2), (2), (NULL) AS dates(day)"
    def shape(body: String): WithCTE =
      sql(s"WITH periods AS ($body) SELECT * FROM periods UNION ALL SELECT * FROM periods").queryExecution.analyzed
        .asInstanceOf[WithCTE]

    val tree    = shape(calendar)
    val anchor  = tree.cteDefs.head
    def planned = CalendarHistory.shareCalendar(spark, tree, anchor.id)(sql(calendar))
    val updated = planned
    updated.cteDefs.head.child.isInstanceOf[LocalRelation] shouldBe true
    updated.cteDefs.head.output shouldBe anchor.output
    val expected = StreamingDatasetAccess.ofRows(spark, tree).collect().toSeq
    StreamingDatasetAccess.ofRows(spark, updated).collect().toSeq should contain theSameElementsAs expected

    val cost    = "spark.sql.files.openCostInBytes"
    val initial = spark.conf.getOption(cost)
    try {
      // Two consumers, two columns plus the null bitmap. Only three of the four rows fit.
      spark.conf.set(cost, "144")
      (planned eq tree) shouldBe true
    } finally initial.fold(spark.conf.unset(cost))(spark.conf.set(cost, _))

    for (
      query <- Seq(
        calendar.replace("SELECT day", "SELECT cast(day as string)"),
        calendar.replace("max(day) OVER ()", "row_number() OVER (ORDER BY day)")
      )
    ) {
      val other = shape(query)
      val kept  = CalendarHistory.shareCalendar(spark, other, other.cteDefs.head.id)(fail("unexpected calendar read"))
      (kept eq other) shouldBe true
    }
  }

  it("limits clock repairs to the changed reporting periods and follows cross-period candidates") {
    val mv = "timeline_result"
    sql("CREATE TABLE moments(subject STRING, day INT, stamp TIMESTAMP, metric INT, code INT) USING DELTA")
    sql("CREATE TABLE timeline_tags(category INT, bonus INT) USING DELTA")
    sql(
      "INSERT INTO moments VALUES ('a',20200101,TIMESTAMP '2020-01-01',2,1),('b',20200102,TIMESTAMP '2020-01-02',4,2),('a',20200103,TIMESTAMP '2020-01-03',40,1),(NULL,20200101,TIMESTAMP '2020-01-01',4,1)"
    )
    sql("INSERT INTO timeline_tags VALUES(1,1),(2,2)")
    sql("ALTER TABLE moments ADD COLUMNS (loaded_at TIMESTAMP)")
    val q = """WITH ticks AS (
     | SELECT day, MAX(stamp) stamp FROM moments GROUP BY day
     |), reading AS (SELECT current_timestamp() AS ts), bounds AS (
     | SELECT t.day AS ref, to_date(cast(t.day as string),'yyyyMMdd') AS d, t.stamp,
     | CASE WHEN t.day=MAX(t.day) OVER () THEN r.ts ELSE t.stamp END AS checked
     | FROM ticks t CROSS JOIN reading r
     |), raw AS (SELECT * FROM moments), observed AS (
     | SELECT m.subject, b.ref, max(m.metric) value, max(v.bonus) bonus
     | FROM raw m CROSS JOIN bounds b LEFT JOIN timeline_tags v ON m.code=v.category
     | WHERE m.day<=b.ref GROUP BY m.subject,b.ref
     |), candidates AS (
     | SELECT DISTINCT subject,value + ref AS label FROM observed WHERE value>=3
     |), support AS (
     | SELECT subject, count(*) cnt FROM candidates GROUP BY subject
     |), detail AS (
     | SELECT subject,ref,bonus,value,rank() OVER (PARTITION BY subject,ref ORDER BY value DESC) r
     | FROM observed
     |)
     |SELECT o.subject,b.d,o.value,o.bonus,s.cnt,year(b.checked) y,o.r
     |FROM detail o JOIN bounds b ON o.ref=b.ref
     |LEFT JOIN support s ON o.subject <=> s.subject""".stripMargin
    val createdAt = Instant.parse("2023-12-31T12:00:00Z")
    EvaluationClock.withFixedClock(createdAt) {
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $q")
    }
    val meta     = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get
    val schemas  = meta.sourceTables.map(n => n -> spark.table(n).schema).toMap
    val analyzed = sql(q).queryExecution.analyzed
    val captured = CdfCreateSnapshots.capture(spark, meta.sourceTables, schemas, Nil, analyzed)
    val source   = meta.sourceTables.head
    val retained = captured.withInput(source, () => spark.table(source))
    val clock    = meta.properties(ClockedCdf.Property)
    val warmOnly = new ExactTextCdf.ClockedWindow(spark, meta, retained, clock, durableGroups = true)
    val eligible = new ExactTextCdf.ClockedWindow(
      spark,
      meta,
      captured,
      clock,
      durableGroups = true,
      definition = Some(analyzed)
    )
    val target = DeltaLog.forTable(spark, new Path(meta.location)).update()
    ExactTextCdf.forgetProofsForTesting()
    warmOnly.warmKnown shouldBe false
    warmOnly.remember(meta.lastVersion)
    warmOnly.warmKnown shouldBe true
    warmOnly.groupedEvidence(target) shouldBe None
    eligible.known shouldBe true
    eligible.warmKnown shouldBe false
    eligible.groupedRecorded(target) shouldBe true
    ExactTextCdf.forgetProofsForTesting()

    def groupProofs = RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(mv) && r.stepName == "stored_rows_proof")
    val afterCreate        = Instant.parse("2024-01-01T12:00:00Z")
    val beforeFirstRefresh = groupProofs
    EvaluationClock.withFixedClock(afterCreate) { refreshMv(mv) }
    mvDataVersion(mv) should be > target.version
    groupProofs shouldBe beforeFirstRefresh
    assertMvCorrect(mv, atInstant(q, afterCreate))

    def recognized(query: String) = CalendarHistory
      .plan(spark, sql(query).queryExecution.analyzed, meta.sourceTables, java.time.Instant.now())
      .isDefined
    recognized(q) shouldBe true
    recognized(q.replace("PARTITION BY subject,ref", "PARTITION BY subject")) shouldBe false
    recognized(q.replace("o.ref=b.ref", "o.ref>=b.ref")) shouldBe false
    recognized(q.replace("year(b.checked)", "year(current_timestamp())")) shouldBe false

    def check(dml: String): Unit = {
      sql(dml)
      refreshMv(mv)
      assertMvCorrect(mv, atRefreshClock(mv, q))
    }
    val labels = ClockedCdf.KeySlice(
      Seq(sql("SELECT DATE '2020-01-03' AS d"), sql("SELECT 'a' AS subject")),
      _ => fail("unexpected write"),
      None,
      keepDistinct = true
    )
    labels.predicate((keys, _) => Some(keys.columns.head)) shouldBe Some("d OR subject")
    labels.predicate((keys, _) => Option(keys.columns.head).filter(_ == "d")) shouldBe None
    labels.predicate((_, _) => Some("false")) shouldBe Some("false")
    // A new period changes the number of candidates even for unchanged subjects.
    check("INSERT INTO moments VALUES ('a',20200104,TIMESTAMP '2020-01-04',50,1,NULL)")
    val beforeCold = groupProofs
    ExactTextCdf.forgetProofsForTesting()
    check("DELETE FROM moments WHERE day=20200104")
    groupProofs shouldBe beforeCold
    check("UPDATE timeline_tags SET bonus=51 WHERE category=1")
    check("UPDATE moments SET subject='a' WHERE subject='b'")
    // A replacement can change every input load timestamp. A star in an
    // intermediate CTE must not turn it into a change to every subject.
    val rewritten = mvDataVersion(mv)
    check("UPDATE moments SET loaded_at = current_timestamp()")
    def daysSince(version: Long) = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation(mv))
      .select("d")
      .distinct()
      .collect()
      .map(_.getDate(0).toString)
      .toSeq
    daysSince(rewritten) shouldBe Seq("2020-01-03")
    val before = mvDataVersion(mv)
    spark.newSession().sql(s"OPTIMIZE delta.`${mvDataLocation(mv)}` ZORDER BY (subject)").collect()
    mvDataVersion(mv) should be > before
    val next        = LocalDate.now(ZoneOffset.UTC).plusDays(370).atStartOfDay(ZoneOffset.UTC).toInstant
    val beforeClock = groupProofs
    ExactTextCdf.forgetProofsForTesting()
    EvaluationClock.withFixedClock(next) { refreshMv(mv) }
    groupProofs shouldBe beforeClock
    assertMvCorrect(mv, atInstant(q, next))
    daysSince(before) shouldBe Seq("2020-01-03")

    CommandLocalState.withDmlBypass {
      sql(s"UPDATE delta.`${mvDataLocation(mv)}` SET value = -1 WHERE subject = 'a'").collect()
    }
    acknowledgeTarget(mv)
    ExactTextCdf.forgetProofsForTesting()
    sql("UPDATE timeline_tags SET bonus=41 WHERE category=2")
    val corrupted = mvDataVersion(mv)
    val refusal = intercept[org.apache.spark.sql.AnalysisException] {
      EvaluationClock.withFixedClock(next) { refreshMv(mv) }
    }
    refusal.getMessage should include("the rows it stores")
    mvDataVersion(mv) shouldBe corrupted
  }
}
