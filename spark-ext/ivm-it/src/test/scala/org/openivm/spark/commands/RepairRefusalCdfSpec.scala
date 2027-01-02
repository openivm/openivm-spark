package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** The first refresh computes a view that loads quickly. That the second, which tries the repair, cannot build it must
  * not fail a STRICT refresh.
  */
class RepairRefusalCdfSpec extends IvmParitySpecBase("repair-refusal") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.RepairLimitMinMsKey -> "1")

  // A filtered MAX_BY below a ranking: a change of its input names no owner the repair could follow.
  private val hardware =
    """WITH os_current AS (
      |  SELECT last_known.* FROM (
      |    SELECT MAX_BY(STRUCT(*), STRUCT(started, *)) FILTER (WHERE started IS NOT NULL) AS last_known
      |    FROM rrf_os GROUP BY machine
      |  ) AS latest
      |), latest_infrastructure AS (
      |  SELECT machine, provider, cores FROM (
      |    SELECT i.machine, i.provider, i.cores, ROW_NUMBER() OVER (
      |      PARTITION BY i.machine ORDER BY i.ingested DESC, i.started DESC, STRUCT(*)) AS rn
      |    FROM rrf_infrastructure i
      |  ) ranked WHERE rn = 1
      |), latest_os AS (
      |  SELECT machine, os FROM (
      |    SELECT o.machine, o.os, ROW_NUMBER() OVER (
      |      PARTITION BY o.machine ORDER BY o.ingested DESC, o.started DESC, STRUCT(*)) AS rn
      |    FROM os_current o
      |  ) ranked WHERE rn = 1
      |), deduped AS (
      |  SELECT i.machine, i.provider, i.cores, o.os
      |  FROM latest_infrastructure i INNER JOIN latest_os o ON i.machine = o.machine
      |), retained AS (
      |  SELECT h.machine, h.provider, CAST(h.cores AS INT) AS cores, h.os, ROW_NUMBER() OVER (
      |    PARTITION BY h.machine ORDER BY h.started DESC, STRUCT(*)) AS rn
      |  FROM rrf_observed h LEFT ANTI JOIN deduped c ON h.machine = c.machine
      |  WHERE NOT h.is_deleted
      |)
      |SELECT machine, provider, cores, os FROM deduped
      |UNION ALL
      |SELECT machine, provider, cores, os FROM retained WHERE rn = 1""".stripMargin

  private def steps(view: String) = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(view))

  /** The attempts a refresh of `view` made, why its repair refused, and the step that wrote the view. */
  private def refresh(view: String, body: String): (Int, Option[String], String) = {
    val before = steps(view).map(_.refreshId).toSet
    refreshMv(view)
    assertMvCorrect(view, body)
    val added  = steps(view).filterNot(step => before(step.refreshId))
    val chosen = added.filter(s => s.stepName.endsWith("repair_limit") && s.detail.startsWith("decision=compute_first"))
    val written = added.map(_.stepName).filter(s => s.endsWith("_recompute_diff") || s.endsWith("_repair_refused"))
    withClue(s"$view: ${added.map(s => s.stepName -> s.detail)}") {
      chosen.size shouldBe 1
      written.size shouldBe 1
    }
    val why = chosen.head.detail.split("repair_refused=", 2).lift(1)
    (added.map(_.refreshId).toSet.size, why, written.head)
  }

  private def identifier(view: String) = spark.sessionState.sqlParser.parseTableIdentifier(view)

  it("names a late STRICT clock refusal without publishing rows or source versions") {
    val view = "rrf_late_reason"
    val body =
      "SELECT k, d, v FROM (SELECT k, d, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY d DESC, v DESC) AS rn " +
        "FROM rrf_late_input WHERE d >= DATE_SUB(CURRENT_DATE(), 7)) WHERE rn = 1"
    def on(day: Int)(statement: String) =
      EvaluationClock.withFixedClock(java.time.Instant.parse(s"2026-02-0${day}T12:00:00Z"))(sql(statement).collect())
    sql("CREATE TABLE rrf_late_input (k INT, d DATE, v INT) USING DELTA")
    sql("INSERT INTO rrf_late_input VALUES (1, DATE'2026-02-01', 10), (2, DATE'2026-02-02', 20)")
    on(5)(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body")
    val stored  = MvCatalog.lookup(spark, identifier(view)).get
    val version = DeltaTableVersion.requireLatest(spark, stored.location)
    val before  = sql(s"SELECT k, d, v FROM $view").localCheckpoint(eager = true)
    sql("INSERT INTO rrf_late_input VALUES (1, DATE'2026-02-06', 30)")
    spark.conf.unset(FeatureGate.RepairLimitMinMsKey)
    spark.conf.set(RepairLimit.TestRefusalKey, "tested")
    try {
      val refused = intercept[AnalysisException](on(7)(s"REFRESH MATERIALIZED VIEW $view"))
      Seq(view, "tested", "SET REFRESH POLICY AUTO", "SET REFRESH POLICY FULL").foreach(refused.getMessage should include(_))
      refused.getCause shouldBe a[WindowPartitionKeys.Unproven]
      val after = MvCatalog.lookup(spark, identifier(view)).get
      after.lastVersion shouldBe stored.lastVersion
      after.changeWatermarks shouldBe stored.changeWatermarks
      DeltaTableVersion.requireLatest(spark, stored.location) shouldBe version
      val current = sql(s"SELECT k, d, v FROM $view")
      before.exceptAll(current).count() shouldBe 0L
      current.exceptAll(before).count() shouldBe 0L
    } finally {
      spark.conf.unset(RepairLimit.TestRefusalKey)
      spark.conf.set(FeatureGate.RepairLimitMinMsKey, "1")
      before.unpersist(blocking = true)
    }
  }

  it("computes a view whose repair refuses and tries the repair again only under another build") {
    sql("CREATE TABLE rrf_os (machine STRING, started BIGINT, ingested BIGINT, os STRING) USING DELTA")
    sql(
      "CREATE TABLE rrf_infrastructure (machine STRING, started BIGINT, ingested BIGINT, provider STRING, cores INT) " +
        "USING DELTA"
    )
    sql(
      "CREATE TABLE rrf_observed (machine STRING, provider STRING, cores BIGINT, os STRING, started BIGINT, " +
        "is_deleted BOOLEAN) USING DELTA"
    )
    sql("INSERT INTO rrf_os SELECT concat('m', id % 40), id, id, concat('os', id % 3) FROM range(80)")
    sql("INSERT INTO rrf_infrastructure SELECT concat('m', id % 30), id, id, 'p', CAST(id % 5 AS INT) FROM range(60)")
    sql("INSERT INTO rrf_observed SELECT concat('m', id % 50), 'q', id % 7, 'seen', id, id % 11 = 0 FROM range(100)")
    val view = "rrf_hardware"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $hardware")

    def change(n: Int): Unit = {
      sql(s"INSERT INTO rrf_os VALUES ('m$n', ${1000 + n}, ${1000 + n}, 'new$n')")
      sql(s"UPDATE rrf_infrastructure SET cores = ${20 + n} WHERE machine = 'm${n + 5}'")
    }
    val refused = Some("Cannot trace independent MIN_BY or MAX_BY owners")
    change(1)
    refresh(view, hardware) shouldBe ((1, None, "window_recompute_diff"))
    // The attempt that refuses, then the one that computes.
    change(2)
    refresh(view, hardware) shouldBe ((2, refused, "window_repair_refused"))
    Seq(3, 4).foreach { n =>
      change(n)
      refresh(view, hardware) shouldBe ((1, refused, "window_repair_refused"))
    }
    spark.conf.set(MaintenanceBuild.TestBuildKey, "next")
    try {
      change(5)
      refresh(view, hardware) shouldBe ((2, refused, "window_repair_refused"))
    } finally spark.conf.unset(MaintenanceBuild.TestBuildKey)

    // A computation the rule or the view's ties do not allow leaves the refusal, and the view as it is.
    change(6)
    val version = MvCatalog.lookup(spark, identifier(view)).get.lastVersion
    def refuses(): Unit = {
      val message = intercept[Exception](refreshMv(view)).getMessage
      Seq(view, "MIN_BY or MAX_BY", "SET REFRESH POLICY FULL").foreach(message should include(_))
      MvCatalog.lookup(spark, identifier(view)).get.lastVersion shouldBe version
    }
    spark.conf.unset(FeatureGate.RepairLimitMinMsKey)
    try refuses()
    finally spark.conf.set(FeatureGate.RepairLimitMinMsKey, "1")
    val stored = MvCatalog.lookup(spark, identifier(view)).get
    MvCatalog.upsert(spark, stored.copy(properties = stored.properties + (TieOrder.DependentKey -> "true")))
    refuses()
  }

  it("repairs a view whatever its last times were unless the limit is set") {
    sql("CREATE TABLE rrd_events (machine STRING, at INT, cores INT) USING DELTA")
    sql("INSERT INTO rrd_events VALUES ('a', 1, 1), ('a', 2, 2), ('b', 1, 3)")
    val view = "rrd_running"
    val body =
      "SELECT machine, at, SUM(cores) OVER (PARTITION BY machine ORDER BY at ROWS UNBOUNDED PRECEDING) AS total " +
        "FROM rrd_events"
    val costs = Map(
      RepairLimit.RepairMsProperty  -> RepairLimit.recorded(600000L, RepairLimit.cluster(spark)),
      RepairLimit.ComputeMsProperty -> RepairLimit.recorded(1L, RepairLimit.cluster(spark))
    )
    def decisions(change: String): Seq[String] = {
      val stored = MvCatalog.lookup(spark, identifier(view)).get
      stored.properties should contain key RecomputeDiff.LoadMsProperty
      MvCatalog.upsert(spark, stored.copy(properties = stored.properties ++ costs))
      val before = steps(view).map(_.refreshId).toSet
      sql(change)
      refreshMv(view)
      assertMvCorrect(view, body)
      steps(view)
        .filter(s => !before(s.refreshId) && s.stepName.endsWith("repair_limit"))
        .map(_.detail.takeWhile(_ != ';'))
    }
    def saved = MvCatalog.lookup(spark, identifier(view)).get.properties.filter { case (key, _) => costs.contains(key) }

    spark.conf.unset(FeatureGate.RepairLimitMinMsKey)
    try {
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body")
      decisions("UPDATE rrd_events SET cores = 5 WHERE machine = 'a' AND at = 1")
        .filterNot(_ == "decision=repair") shouldBe empty
      saved shouldBe costs
    } finally spark.conf.set(FeatureGate.RepairLimitMinMsKey, "1")
    decisions("UPDATE rrd_events SET cores = 6 WHERE machine = 'a' AND at = 1") shouldBe Seq("decision=compute_first")
  }

  it("records a grouped trial under its repair family") {
    MvCommandHelper.withSessionConf(
      spark,
      Map("spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true")
    ) {
      sql("CREATE TABLE rrt_cores (machine STRING, cores INT) USING DELTA")
      sql("INSERT INTO rrt_cores VALUES ('a', 1), ('b', 2)")
      val view = "rrt_systems"
      val body =
        "SELECT machine, COUNT(DISTINCT cores) AS n, MAX(cores) AS hi, MIN(cores) AS lo " +
          "FROM rrt_cores GROUP BY machine"
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body")
      val stored = MvCatalog.lookup(spark, identifier(view)).get
      stored.refreshType shouldBe org.openivm.spark.common.RefreshTypeCode.GroupRecompute
      MvCatalog.upsert(
        spark,
        stored.copy(properties =
          stored.properties - RepairLimit.RepairMsProperty +
            (RepairLimit.ComputeMsProperty -> RepairLimit.recorded(600000L, RepairLimit.cluster(spark)))
        )
      )
      val before = steps(view).map(_.refreshId).toSet
      sql("INSERT INTO rrt_cores VALUES ('a', 3)")
      refreshMv(view)
      assertMvCorrect(view, body)
      MvCatalog.lookup(spark, identifier(view)).get.lastVersion should be > stored.lastVersion
      val added = steps(view).filterNot(step => before(step.refreshId))
      val trial = added.filter(s => s.stepName == "group_repair_limit" && s.detail.startsWith("decision=trial;"))
      trial.size shouldBe 1
      trial.head.detail should include(";compute_ms=600000")
      trial.head.detail.split("repair_ms=", 2)(1).takeWhile(_ != ';').toLong should be > 0L
      added.exists(_.stepName == "window_repair_limit") shouldBe false
    }
  }

  it("computes a joined group view whose repair refuses") {
    sql("CREATE TABLE rrg_os (machine STRING, started BIGINT, os STRING) USING DELTA")
    sql("CREATE TABLE rrg_cores (machine STRING, cores INT) USING DELTA")
    sql("INSERT INTO rrg_os SELECT concat('m', id % 40), id, concat('os', id % 3) FROM range(80)")
    sql("INSERT INTO rrg_cores SELECT concat('m', id % 30), CAST(id % 5 AS INT) FROM range(60)")
    val body =
      """WITH os_current AS (
        |  SELECT last_known.* FROM (
        |    SELECT MAX_BY(STRUCT(*), STRUCT(started, *)) FILTER (WHERE started IS NOT NULL) AS last_known
        |    FROM rrg_os GROUP BY machine
        |  ) AS latest
        |)
        |SELECT o.os, COUNT(*) AS n, MAX(c.cores) AS cores
        |FROM os_current o JOIN rrg_cores c ON o.machine = c.machine GROUP BY o.os""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW rrg_systems REFRESH POLICY INCREMENTAL STRICT AS $body")
    val refused = Some("Cannot trace independent MIN_BY or MAX_BY owners")
    (1 to 3).map { n =>
      sql(s"INSERT INTO rrg_os VALUES ('m$n', ${1000 + n}, 'new$n')")
      sql(s"DELETE FROM rrg_cores WHERE machine = 'm${n + 9}'")
      refresh("rrg_systems", body)
    } shouldBe Seq(
      (1, None, "group_recompute_diff"),
      (2, refused, "group_repair_refused"),
      (1, refused, "group_repair_refused")
    )
  }

  it("computes a view that reads the clock where its repair refuses, and the next time without trying it") {
    sql("CREATE TABLE rrc_facts (k STRING, d DATE, id INT) USING DELTA")
    sql(
      "INSERT INTO rrc_facts SELECT IF(id % 9 = 4, NULL, concat('k', id % 9)), " +
        "DATE'2026-02-01' + CAST(id % 9 AS INT), CAST(id AS INT) FROM range(200)"
    )
    val body =
      "SELECT k, d, id FROM (SELECT k, d, id, ROW_NUMBER() OVER (PARTITION BY k ORDER BY d DESC, id DESC) AS rn " +
        "FROM rrc_facts WHERE d >= DATE_SUB(CURRENT_DATE(), 7)) WHERE rn = 1"
    def on(day: Int)(statement: String): Unit =
      EvaluationClock.withFixedClock(java.time.Instant.parse(s"2026-02-0${day}T12:00:00Z"))(sql(statement))
    on(5)(s"CREATE MATERIALIZED VIEW rrc_latest REFRESH POLICY INCREMENTAL STRICT AS $body")
    spark.conf.set(RepairLimit.TestRefusalKey, "tested")
    try
      Seq(7, 8, 9).zipWithIndex.foreach { case (day, n) =>
        val version = MvCatalog.lookup(spark, identifier("rrc_latest")).get.lastVersion
        val before  = spark.table("rrc_latest").collect().toSeq
        val known   = steps("rrc_latest").map(_.refreshId).toSet
        sql(s"INSERT INTO rrc_facts VALUES ('k$n', DATE'2026-02-20', ${900 + n})")
        sql(s"DELETE FROM rrc_facts WHERE k = 'k${n + 5}'")
        on(day)("REFRESH MATERIALIZED VIEW rrc_latest")
        assertMvCorrect("rrc_latest", body.replace("CURRENT_DATE()", s"DATE'2026-02-0$day'"))
        val added     = steps("rrc_latest").filterNot(s => known(s.refreshId))
        val decisions = added.filter(_.stepName == "window_repair_limit").map(_.detail)
        withClue(s"$day: $decisions") {
          added.map(_.refreshId).distinct.size shouldBe 1
          decisions.last should (startWith("decision=compute_first") and include("repair_refused=tested"))
          // Only the first refresh tries the repair.
          decisions.exists(_.startsWith("decision=repair")) shouldBe (n == 0)
        }
        val feed = spark.read
          .format("delta")
          .option("readChangeFeed", "true")
          .option("startingVersion", version + 1)
          .load(mvDataLocation("rrc_latest"))
        def images(kind: String) = feed.where(s"_change_type = '$kind'").select("k", "d", "id").collect().toSeq
        val after                = spark.table("rrc_latest").collect().toSeq
        images("delete").toSet shouldBe (before diff after).toSet
        images("insert").toSet shouldBe (after diff before).toSet
      }
    finally spark.conf.unset(RepairLimit.TestRefusalKey)
  }
}
