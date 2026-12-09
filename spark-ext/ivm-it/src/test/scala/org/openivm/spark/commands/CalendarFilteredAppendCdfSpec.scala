package org.openivm.spark.commands

import org.openivm.spark.common.{MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{LocalDate, ZoneId}

class CalendarFilteredAppendCdfSpec extends IvmParitySpecBase("calendar-filtered-append") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.profile.refresh" -> "true",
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
}
