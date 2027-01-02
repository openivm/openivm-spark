package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A refresh rebuilds a view, and the views behind it, where that took less time than refreshing them. */
class RebuildCostGuardCdfSpec extends IvmParitySpecBase("rebuild-cost-guard") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey   -> "true",
    FeatureGate.RepairLimitMinMsKey -> "3000",
    FeatureGate.CostGuardRebuildKey -> "true"
  )

  private val queries = Seq(
    "rcg_ranked" -> "SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v DESC, id) AS rn FROM rcg_events",
    "rcg_named"  -> "SELECT r.id, r.rn, n.name FROM rcg_ranked r JOIN rcg_names n ON r.g = n.g",
    "rcg_totals" -> "SELECT name, COUNT(*) AS n, SUM(rn) AS s FROM rcg_named GROUP BY name"
  )
  private val Seq(ranked, named, totals) = queries.map(_._1)
  private val rebuilt                    = "full_refresh_executed"
  private val refreshed                  = "incremental_executed"

  private def meta(view: String) = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  /** Records what loading `view` and what refreshing it took. */
  private def took(view: String, load: Option[Long], refresh: Long): Unit = {
    val cluster = RepairLimit.cluster(spark)
    val times = load.map(RecomputeDiff.LoadMsProperty -> _.toString) ++ Map(
      RepairLimit.ClusterProperty  -> cluster,
      RepairLimit.RepairMsProperty -> RepairLimit.recorded(refresh, cluster)
    )
    MvCatalog.updateProperties(
      spark,
      meta(view).name,
      meta(view).properties - RecomputeDiff.LoadMsProperty - RepairLimit.ComputeMsProperty ++ times
    )
  }

  private def outcome(view: String): String = {
    val known = RefreshProfileCatalog.scanAll(spark).map(_.refreshId).toSet
    refreshMv(view)
    RefreshProfileCatalog
      .scanAll(spark)
      .filterNot(step => known(step.refreshId))
      .filter(_.stepName == "total_refresh")
      .map(_.detail.split("outcome=")(1).takeWhile(_ != ';'))
      .last
  }

  private def outcomes(): Seq[String] = queries.map { case (view, query) =>
    val found = outcome(view)
    assertMvCorrect(view, query)
    found
  }

  it("rebuilds a view where that pays along every view behind it, and refreshes it otherwise") {
    sql("CREATE TABLE rcg_events (id INT, g STRING, v INT) USING DELTA")
    sql("CREATE TABLE rcg_names (g STRING, name STRING) USING DELTA")
    sql("INSERT INTO rcg_events SELECT CAST(id AS INT), concat('g', id % 7), CAST(id % 11 AS INT) FROM range(200)")
    sql("INSERT INTO rcg_names SELECT concat('g', id), concat('n', id % 3) FROM range(7)")
    queries.foreach { case (view, query) =>
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
    var next = 1000
    def change(): Unit = {
      sql(s"INSERT INTO rcg_events VALUES ($next, 'g1', 5), (${next + 1}, NULL, 50)")
      sql(s"DELETE FROM rcg_events WHERE id = ${next - 990}")
      next += 2
    }
    change()
    outcomes() shouldBe Seq(refreshed, refreshed, refreshed)

    took(ranked, Some(4000L), 20000L)
    took(named, Some(5000L), 4000L)
    took(totals, Some(3000L), 6000L)
    change()
    outcomes() shouldBe Seq(rebuilt, rebuilt, rebuilt)
    outcomes().foreach(_ should not be rebuilt)
    meta(ranked).properties(RepairLimit.RepairMsProperty) should startWith("19000;")

    // Rebuilding the first would take the second along, which takes longer than refreshing both.
    took(ranked, Some(4000L), 20000L)
    took(named, Some(90000L), 4000L)
    took(totals, Some(4000L), 6000L)
    change()
    outcomes() shouldBe Seq(refreshed, refreshed, rebuilt)

    took(named, None, 4000L)
    took(ranked, Some(4000L), 20000L)
    took(totals, Some(5000L), 6000L)
    change()
    outcomes() shouldBe Seq(refreshed, refreshed, refreshed)
  }

  it("computes a view over Delta inputs from the changes it accepted, which skip what it skips") {
    sql("CREATE TABLE rcg_log (k INT, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false')")
    sql("INSERT INTO rcg_log VALUES (1, 10), (1, 10), (2, 20), (3, 30)")
    val views = Seq("rcg_whole", "rcg_repaired")
    views.foreach { view =>
      sql(
        s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS SELECT k, v, COUNT(*) AS n " +
          "FROM rcg_log WITH ('changeFeedMode' = 'log', 'skipChangeCommits' = 'true') GROUP BY k, v"
      )
    }
    sql(s"CREATE MATERIALIZED VIEW rcg_reader REFRESH POLICY INCREMENTAL STRICT AS SELECT k, n FROM ${views.head}")
    sql("DELETE FROM rcg_log WHERE k = 1")
    sql("INSERT INTO rcg_log VALUES (2, 20), (4, NULL)")
    took(views.head, Some(4000L), 20000L)
    took("rcg_reader", Some(3000L), 3500L)
    (views :+ "rcg_reader").map(outcome) shouldBe Seq(rebuilt, refreshed, rebuilt)
    sql("INSERT INTO rcg_log VALUES (4, NULL)")
    (views :+ "rcg_reader").foreach(took(_, Some(4000L), 3000L))
    (views :+ "rcg_reader").map(outcome) shouldBe Seq(refreshed, refreshed, refreshed)
    val rows = "SELECT * FROM VALUES (1, 10, 2L), (2, 20, 2L), (3, 30, 1L), (4, NULL, 2L) AS t(k, v, n)"
    views.foreach(view => assertMvCorrect(view, rows))
    assertMvCorrect("rcg_reader", s"SELECT k, n FROM ($rows)")
  }

  it("recovers a rebuild that stopped before it was recorded") {
    sql("INSERT INTO rcg_events VALUES (4000, 'g3', 7)")
    sql("INSERT INTO rcg_log VALUES (5, 50)")
    Seq(ranked, "rcg_whole").foreach { view =>
      took(view, Some(4000L), 20000L)
      intercept[Exception](CommandConcurrencyInjection.withBeforeRefreshFinalize {
        throw new CommandConcurrencyInjection.SimulatedCrash("write")
      }(refreshMv(view)))
      mvDataVersion(view) shouldBe meta(view).lastVersion + 1L
    }
    outcomes()
    Seq("rcg_whole", "rcg_repaired", "rcg_reader").foreach(outcome)
    assertMvCorrect("rcg_whole", "SELECT * FROM rcg_repaired")
    assertMvCorrect("rcg_reader", "SELECT k, n FROM rcg_repaired")
    sql("INSERT INTO rcg_events VALUES (4001, 'g3', 8)")
    outcomes()
  }

  it("leaves a view to its refresh under SQL settings that changed or skip unreadable files") {
    sql("INSERT INTO rcg_events VALUES (4050, 'g3', 7)")
    Seq(ranked, named).foreach { view =>
      took(ranked, Some(4000L), 20000L)
      took(named, Some(4000L), 20000L)
      val before = mvDataVersion(view)
      Seq(
        ("spark.sql.session.timeZone", "Pacific/Auckland", "settings"),
        ("spark.sql.files.ignoreMissingFiles", "true", "strict file reads")
      ).foreach { case (key, value, refusal) =>
        MvCommandHelper.withSessionConf(spark, Map(key -> value)) {
          intercept[Exception](refreshMv(view)).getMessage should include(refusal)
        }
      }
      mvDataVersion(view) shouldBe before
      meta(view).properties.keys should not contain "_ivm_rebuild_failed"
      refreshMv(view)
    }
    outcomes()
  }

  it("refreshes a view whose rebuild failed, and one whose input was altered or replaced") {
    def pays(): Unit = queries.foreach { case (view, _) => took(view, Some(4000L), 20000L) }
    sql("INSERT INTO rcg_events VALUES (4100, 'g3', 7)")
    pays()
    val failures = new java.util.concurrent.atomic.AtomicInteger
    CommandConcurrencyInjection.withBeforeRefreshCapture {
      if (failures.getAndIncrement() == 0) throw new IllegalStateException("no rebuild")
    }(outcome(ranked)) shouldBe refreshed
    outcomes()
    sql("INSERT INTO rcg_events VALUES (4101, 'g3', 7)")
    pays()
    outcomes().head shouldBe refreshed
    MvCatalog.updateProperties(spark, meta(ranked).name, meta(ranked).properties - "_ivm_rebuild_failed")

    sql("ALTER TABLE rcg_events SET TBLPROPERTIES ('owner.note' = 'checked')")
    sql("INSERT INTO rcg_events VALUES (4102, 'g3', 7)")
    pays()
    outcomes().head shouldBe refreshed
    sql("INSERT INTO rcg_events VALUES (4103, 'g3', 7)")
    pays()
    outcomes() shouldBe Seq(rebuilt, rebuilt, rebuilt)
  }

  it("keeps a table's clustering, and overwrites any other without a predicate in files of the size a load writes") {
    sql(
      "CREATE MATERIALIZED VIEW rcg_clustered CLUSTER BY (g) REFRESH POLICY INCREMENTAL STRICT AS " +
        "SELECT g, COUNT(*) AS n FROM rcg_events GROUP BY g"
    )
    sql("INSERT INTO rcg_events VALUES (4002, 'g5', 9)")
    Seq(ranked -> false, "rcg_clustered" -> true).foreach { case (view, clustered) =>
      took(view, Some(4000L), 20000L)
      took(named, Some(5000L), 4000L)
      took(totals, Some(3000L), 6000L)
      MvCommandHelper.withSessionConf(
        spark,
        Map("spark.sql.shuffle.partitions" -> "8", "spark.sql.adaptive.coalescePartitions.enabled" -> "false")
      ) {
        outcome(view) shouldBe rebuilt
      }
      val table  = s"delta.`${meta(view).location}`"
      val detail = sql(s"DESCRIBE DETAIL $table").head()
      detail.getAs[Seq[String]]("clusteringColumns").nonEmpty shouldBe clustered
      detail.getAs[Long]("numFiles") shouldBe 1L
      sql(s"DESCRIBE HISTORY $table LIMIT 1")
        .head()
        .getAs[Map[String, String]]("operationParameters")
        .get("predicate")
        .exists(_.contains("true")) shouldBe clustered
    }
    assertMvCorrect("rcg_clustered", "SELECT g, COUNT(*) AS n FROM rcg_events GROUP BY g")
    outcomes()
  }

  it("refreshes a view under the default setting") {
    spark.conf.set(FeatureGate.CostGuardRebuildKey, "false")
    try {
      queries.foreach { case (view, _) => took(view, Some(4000L), 20000L) }
      sql("INSERT INTO rcg_events VALUES (5000, 'g2', 1)")
      outcomes() shouldBe Seq(refreshed, refreshed, refreshed)
    } finally spark.conf.set(FeatureGate.CostGuardRebuildKey, "true")
  }
}
