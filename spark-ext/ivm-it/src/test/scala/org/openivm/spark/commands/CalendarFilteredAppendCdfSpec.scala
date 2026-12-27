package org.openivm.spark.commands

import org.openivm.spark.common.{CdfChangeBatch, ChangeWatermark, FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, LocalDate, ZoneId, ZoneOffset}

class CalendarFilteredAppendCdfSpec extends IvmParitySpecBase("calendar-filtered-append") with CdfMode {
  // CURRENT_DATE() must not roll over mid-suite: use the non-JVM fixed offset whose local time is nearest noon.
  private lazy val sessionZone: String = {
    val now = Instant.now()
    val jvm = ZoneId.systemDefault().getRules.getOffset(now)
    (-12 to 14)
      .map(ZoneOffset.ofHours)
      .filterNot(_ == jvm)
      .minBy(offset => math.abs(now.atOffset(offset).toLocalTime.toSecondOfDay - 12 * 3600))
      .getId
  }

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.profile.refresh" -> "true",
    "spark.sql.session.timeZone"    -> sessionZone,
    AppendOnlyProjection.EnabledKey -> "true"
  )

  it("appends with a stable date filter and refreshes the whole interval after the day or source changes") {
    val source = "calendar_events"
    val view   = "calendar_fact"
    val query =
      s"""SELECT id, payload FROM $source
         |WHERE event_date >= DATE_FORMAT(DATE_SUB(CURRENT_DATE(), 2), 'yyyyMMdd')""".stripMargin
    sql(s"CREATE TABLE $source (id BIGINT, event_date STRING, payload STRING) USING DELTA")
    sql(s"""INSERT INTO $source VALUES
           |  (1, DATE_FORMAT(CURRENT_DATE(), 'yyyyMMdd'), 'today'),
           |  (2, DATE_FORMAT(DATE_SUB(CURRENT_DATE(), 2), 'yyyyMMdd'), 'boundary'),
           |  (3, DATE_FORMAT(DATE_SUB(CURRENT_DATE(), 3), 'yyyyMMdd'), 'old')""".stripMargin)
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY AUTO AS $query")
    val name = spark.sessionState.sqlParser.parseTableIdentifier(view)
    val meta = MvCatalog.lookup(spark, name).get
    meta.refreshType shouldBe RefreshTypeCode.FullRefresh
    meta.properties.contains(AppendOnlyProjection.DateSnapshotKey) shouldBe true

    val binaryStyleKey = "spark.sql.binaryOutputStyle"
    val initialStyle   = spark.conf.getOption(binaryStyleKey)
    spark.conf.set(binaryStyleKey, if (initialStyle.contains("UTF-8")) "HEX" else "UTF-8")
    try
      for (id <- Seq(4, 5)) {
        sql(s"INSERT INTO $source VALUES ($id, DATE_FORMAT(CURRENT_DATE(), 'yyyyMMdd'), 'new')")
        val before = mvDataVersion(view)
        refreshMv(view)
        val signs = spark.read
          .format("delta")
          .option("readChangeFeed", "true")
          .option("startingVersion", (before + 1).toString)
          .load(mvDataLocation(view))
          .groupBy("_change_type")
          .count()
          .collect()
          .map(_.toSeq)
          .toSeq
        signs shouldBe Seq(Seq("insert", 1L))
        assertMvCorrect(view, query)
      }
    finally initialStyle.fold(spark.conf.unset(binaryStyleKey))(spark.conf.set(binaryStyleKey, _))

    val beforeNoop = mvDataVersion(view)
    refreshMv(view)
    mvDataVersion(view) shouldBe beforeNoop
    sql(s"DELETE FROM $source WHERE id = 4")
    refreshMv(view)
    assertMvCorrect(view, query)

    val zoneKey  = "spark.sql.session.timeZone"
    val original = spark.conf.get(zoneKey)
    val today    = LocalDate.now(ZoneId.of(original, ZoneId.SHORT_IDS))
    val other    = Seq("Pacific/Kiritimati", "Etc/GMT+12").find(z => LocalDate.now(ZoneId.of(z)) != today).get
    try {
      spark.conf.set(zoneKey, other)
      val beforeDayChange = mvDataVersion(view)
      refreshMv(view)
      mvDataVersion(view) should be > beforeDayChange
      assertMvCorrect(view, query)
    } finally spark.conf.set(zoneKey, original)

    sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .count(_.getAs[String]("step_name") == "calendar_filter_append") shouldBe 2
  }

  it("maintains date-filtered projections and UNION ALL under strict policy using only signed changes") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    val first  = "calendar_left"
    val second = "calendar_right"
    val date   = "DATE_FORMAT(CURRENT_DATE(), 'yyyyMMdd')"
    val filter = s"day_key >= DATE_FORMAT(DATE_SUB(CURRENT_DATE(), 2), 'yyyyMMdd') AND day_key <= $date"
    for (source <- Seq(first, second)) {
      sql(s"CREATE TABLE $source (id INT, day_key STRING, payload STRING) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1,$date,NULL),(2,$date,'A'),(3,NULL,'hidden'),(4,'19000101','expired')")
    }
    val one = s"SELECT lower(payload) AS value, day_key FROM default.$first WHERE $filter"
    val union =
      s"""WITH l AS ($one), r AS (SELECT payload AS value, day_key FROM default.$second WHERE $filter)
         |SELECT * FROM l UNION ALL SELECT * FROM r UNION ALL SELECT * FROM l""".stripMargin
    val views = Seq("calendar_single" -> one, "calendar_union" -> union)
    views.foreach { case (view, query) =>
      spark.sql(s"CREATE MATERIALIZED VIEW $view USING DELTA PARTITIONED BY (day_key) $policy AS $query")
    }
    def check(expectedInserts: Option[Long] = None): Unit = views.foreach { case (view, query) =>
      val before = mvDataVersion(view)
      refreshMv(view)
      assertMvCorrect(view, query)
      expectedInserts.foreach { n =>
        val changes = spark.read
          .format("delta")
          .option("readChangeFeed", "true")
          .option("startingVersion", before + 1)
          .load(mvDataLocation(view))
        changes.filter("_change_type <> 'insert'").count() shouldBe 0L
        changes.count() shouldBe (if (view == "calendar_single") n else 2 * n)
      }
    }
    sql(s"INSERT INTO $first VALUES (5,$date,NULL),(6,$date,'A'),(7,'29991231','future')")
    check(Some(2L))
    sql(s"UPDATE $first SET day_key = NULL WHERE id = 1")
    sql(s"DELETE FROM $second WHERE id = 1")
    sql(s"INSERT INTO $second VALUES (7,$date,'a')")
    check()
    sql(s"UPDATE $second SET day_key = $date WHERE id = 3")
    check()
    val beforeCancel = mvDataVersion("calendar_union")
    sql(s"INSERT INTO $second VALUES (8,$date,NULL)")
    sql(s"DELETE FROM $second WHERE id = 8")
    check()
    mvDataVersion("calendar_union") shouldBe beforeCancel
    val profile = sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .filter(row => views.exists { case (view, _) => row.getAs[String]("view_name").endsWith(view) })
      .map(_.getAs[String]("step_name"))
    profile.count(_ == "calendar_projection_append") shouldBe 2
    profile.count(_ == "calendar_projection_net") shouldBe 4
    profile should not contain "execute_full_refresh_writer"
  }

  it("appends nested payloads, then repairs their exposed dates on edits and expiry") {
    val source = "calendar_members"
    val view   = "calendar_member_projection"
    val query  = s"SELECT * FROM $source WHERE d BETWEEN date_sub(current_date(),1) AND current_date()"
    sql(s"CREATE TABLE $source (id INT, d DATE, members ARRAY<STRUCT<k:STRING, v:DOUBLE>>) USING DELTA")
    sql(s"""INSERT INTO $source VALUES
           |(1,current_date(),array(named_struct('k','A','v',-0.0D))),
           |(2,current_date(),NULL),(3,date_sub(current_date(),1),NULL),
           |(4,date_add(current_date(),1),array(named_struct('k','B','v',1D)))""".stripMargin)
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(s"INSERT INTO $source SELECT * FROM $source WHERE id=2")
    refreshMv(view)
    assertMvCorrect(view, query)
    sql(s"UPDATE $source SET members=array(named_struct('k','A','v',0.0D)) WHERE id=1")
    sql(s"DELETE FROM $source WHERE id=2")
    refreshMv(view)
    assertMvCorrect(view, query)
    java.lang.Double.doubleToRawLongBits(
      spark.table(view).where("id=1").selectExpr("members[0].v").head().getDouble(0)
    ) shouldBe 0L
    val steps = sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .filter(_.getAs[String]("view_name").endsWith(view))
      .map(_.getAs[String]("step_name"))
    steps should contain("calendar_projection_append")
    steps should contain("calendar_projection_slice")
    steps should not contain "execute_full_refresh_writer"

    val meta     = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    val name     = meta.sourceTables.head
    val zone     = ZoneId.of(spark.sessionState.conf.sessionLocalTimeZone, ZoneId.SHORT_IDS)
    val tomorrow = LocalDate.now(zone).plusDays(1).atStartOfDay(zone).toInstant
    val program =
      ClockedCdf.prepare(spark, query, spark.sql(query).queryExecution.analyzed, meta.sourceTables, tomorrow).get
    val update = program
      .refresh(spark, meta, Map(name -> spark.table(source).schema), Nil, Map.empty, insertOnly = false)
      .collect { case u: ClockedCdf.Update => u }
      .get
    CommandLocalState.withDmlBypass(update.write())
    assertMvCorrect(view, s"SELECT * FROM $source WHERE d BETWEEN current_date() AND date_add(current_date(),1)")
  }

  it("applies the date boundary with and without simultaneous source changes") {
    val source = "calendar_boundary_rows"
    sql(s"CREATE TABLE $source (id INT, d DATE, value STRING) USING DELTA")
    sql(s"""INSERT INTO $source VALUES
      | (1,current_date(),'old'),(2,current_date(),NULL),(3,date_add(current_date(),1),'new'),
      | (4,date_add(current_date(),1),NULL),(5,NULL,'hidden')""".stripMargin)
    val query = s"SELECT value FROM $source WHERE d = current_date()"
    val views = Seq("calendar_tick", "calendar_tick_with_edits")
    views.foreach(v => sql(s"CREATE MATERIALIZED VIEW $v REFRESH POLICY INCREMENTAL STRICT AS $query"))
    // Give the planner tomorrow's instant without changing the session time zone.
    val zone     = ZoneId.of(spark.sessionState.conf.sessionLocalTimeZone, ZoneId.SHORT_IDS)
    val tomorrow = LocalDate.now(zone).plusDays(1).atStartOfDay(zone).toInstant
    for ((view, i) <- views.zipWithIndex) {
      val meta  = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
      val name  = meta.sourceTables.head
      val start = meta.changeWatermarks(name).asInstanceOf[ChangeWatermark.DeltaVersion].version
      val batches =
        if (i == 0) Nil
        else {
          sql(s"UPDATE $source SET d = date_add(current_date(),1) WHERE id = 1")
          Seq(CdfChangeBatch(name, start, start + 1L))
        }
      val plan =
        ClockedCdf.prepare(spark, query, spark.sql(query).queryExecution.analyzed, meta.sourceTables, tomorrow).get
      val action =
        plan.refresh(spark, meta, Map(name -> spark.table(source).schema), batches, Map.empty, insertOnly = false)
      val update = action.collect { case u: ClockedCdf.Update => u }.get
      CommandLocalState.withDmlBypass(update.write())
      assertMvCorrect(view, s"SELECT value FROM $source WHERE d = date_add(current_date(),1)")
    }
  }

  it("switches from FULL without losing the source cut and refuses untracked clocks") {
    val source = "calendar_policy_events"
    val view   = "calendar_policy"
    val query  = s"SELECT id FROM $source WHERE d <= current_date()"
    sql(s"CREATE TABLE $source (id INT, d DATE) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1,current_date())")
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY FULL AS $query")
    sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT")
    val before = mvDataVersion(view)
    refreshMv(view)
    mvDataVersion(view) shouldBe before
    sql(s"INSERT INTO $source VALUES (2,current_date())")
    refreshMv(view)
    assertMvCorrect(view, query)
    // A projected clock is now tracked independently of the date predicate.
    // Exercise both an unchanged source and a signed change at the recorded instant.
    val timed = s"SELECT id, current_timestamp() AS t FROM $source WHERE d <= current_date()"
    sql(s"CREATE MATERIALIZED VIEW tracked_clock REFRESH POLICY INCREMENTAL STRICT AS $timed")
    val name = spark.sessionState.sqlParser.parseTableIdentifier("tracked_clock")
    def checkClock(): Unit = {
      refreshMv("tracked_clock")
      val meta    = MvCatalog.lookup(spark, name).get
      val instant = java.time.Instant.parse(meta.properties(ClockedCdf.Property).takeWhile(_ != '|'))
      val micros  = org.apache.spark.sql.catalyst.util.DateTimeUtils.instantToMicros(instant)
      assertMvCorrect("tracked_clock", timed.replace("current_timestamp()", s"timestamp_micros($micros)"))
    }
    checkClock()
    sql(s"UPDATE $source SET d = date_add(current_date(), 1) WHERE id = 1")
    checkClock()
    val invalid = s"SELECT id FROM $source WHERE CAST(d AS TIMESTAMP) <= current_timestamp()"
    // No lower-bound clock window bounds the input, so only a lookup within the size limit could serve it.
    spark.conf.set(FeatureGate.ClockWindowMaxLookupBytesKey, "1")
    try {
      val refused =
        intercept[Exception](
          sql(s"CREATE MATERIALIZED VIEW unknown_clock REFRESH POLICY INCREMENTAL STRICT AS $invalid")
        )
      refused.getMessage should include(ClockWindow.UnboundedInput)
    } finally spark.conf.unset(FeatureGate.ClockWindowMaxLookupBytesKey)
    spark.catalog.tableExists("unknown_clock") shouldBe false
  }

  it("switches from AUTO to a clock without the load its full refresh compiled") {
    // AUTO compiles these as signed full refreshes, whose stored load names the compile bridge's stand-ins (#447).
    val source = "calendar_auto_events"
    sql(s"CREATE TABLE $source (id INT, d DATE, day STRING, code STRING) USING DELTA")
    def insert(rows: String): Unit =
      sql(s"INSERT INTO $source SELECT id, d, date_format(d, 'yyyyMMdd'), code FROM VALUES $rows AS v(id, d, code)")
    insert(
      "(1, date_sub(current_date(), 3), 'a'), (2, date_sub(current_date(), 2), 'b'), " +
        "(3, date_add(current_date(), 1), 'c')"
    )
    val dated = s"SELECT id, code FROM $source WHERE d <= current_date()"
    val days  = s"SELECT id, code FROM $source WHERE day >= date_format(date_sub(current_date(), 2), 'yyyyMMdd')"
    val views = Seq(
      ("calendar_auto_strict", dated, "INCREMENTAL STRICT"),
      ("calendar_auto_incremental", dated, "INCREMENTAL"),
      ("calendar_auto_days", days, "INCREMENTAL STRICT")
    )
    views.foreach { case (view, query, policy) =>
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY AUTO AS $query")
      val id = spark.sessionState.sqlParser.parseTableIdentifier(view)
      MvCatalog.lookup(spark, id).get.refreshType shouldBe RefreshTypeCode.FullRefresh
      sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY $policy")
      val meta = MvCatalog.lookup(spark, id).get
      meta.properties should contain key ClockedCdf.Property
      meta.refreshType should not be RefreshTypeCode.FullRefresh
      assertMvCorrect(view, query)
    }
    insert("(4, current_date(), 'd'), (5, date_sub(current_date(), 1), 'e')")
    sql(s"""UPDATE $source SET code = 'f', d = date_sub(current_date(), 5),
           | day = date_format(date_sub(current_date(), 5), 'yyyyMMdd') WHERE id = 3""".stripMargin)
    sql(s"DELETE FROM $source WHERE id = 2")
    views.foreach { case (view, query, _) =>
      refreshMv(view)
      assertMvCorrect(view, query)
    }
  }
}
