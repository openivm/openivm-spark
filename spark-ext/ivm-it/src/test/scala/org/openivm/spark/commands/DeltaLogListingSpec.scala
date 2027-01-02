package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.openivm.spark.common.{
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  RefreshTypeCode,
  StatementSnapshots,
  WorkloadFactsRegistry
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

/** A statement looks for new commits of each Delta input once before it takes its locks and once after, not once per
  * step that reads the input. Each look lists the input's `_delta_log`, which [[DeltaLogListings]] counts. The counts
  * are those without the lookup cache, except in the case that turns it on.
  */
class DeltaLogListingSpec extends IvmParitySpecBase("delta-log-listing") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.LookupCacheEnabledKey                    -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "dll_landing",
    "spark.sql.session.timeZone"                         -> "UTC"
  ) ++ DeltaLogListings.SparkConf

  private val Inputs    = (0 until 4).map(i => s"dll_t$i")
  private val Tables    = Inputs :+ "dll_dim"
  private val T0        = Instant.parse("2026-03-05T10:30:00Z")
  private val timestamp = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)

  // A staging view over many feeds: inputs whose change commits the view skips, bounded by the clock, combined with UNION ALL and
  // joined to a dimension by key.
  private val rows: String = {
    val branches = Inputs.map { input =>
      s"""SELECT '$input' AS feed_name, s.id, TRY_CAST(s.logged_at AS TIMESTAMP) AS event_time
         |FROM dll_landing.$input AS s
         |WHERE s.ingested_at >= DATE_TRUNC('HOUR', current_timestamp()) - INTERVAL 48 HOURS""".stripMargin
    }
    s"""WITH source_rows AS (
       |${branches.mkString("\nUNION ALL\n")}
       |)
       |SELECT r.feed_name, r.id, r.event_time,
       |  CASE WHEN d.feed_name IS NULL THEN 'unmatched' ELSE 'staged' END AS outcome
       |FROM source_rows AS r
       |LEFT JOIN dll_dim AS d ON r.feed_name = d.feed_name
       |WHERE r.event_time >= DATE_TRUNC('HOUR', current_timestamp()) - INTERVAL 24 HOURS""".stripMargin
  }

  private def frozen(at: Instant): String =
    rows.replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${timestamp.format(at)}'")

  private lazy val seeded: Unit = {
    spark.sql("CREATE DATABASE IF NOT EXISTS dll_landing")
    sql("CREATE TABLE dll_dim (feed_name STRING) USING DELTA")
    sql("INSERT INTO dll_dim VALUES ('dll_t0'), ('dll_t2')")
    Inputs.foreach { input =>
      sql(
        s"CREATE TABLE dll_landing.$input (id STRING, logged_at STRING, ingested_at TIMESTAMP) USING DELTA"
      )
      sql(s"INSERT INTO dll_landing.$input VALUES ('a', '2026-03-05 09:00:00', TIMESTAMP '2026-03-05 09:10:00')")
      sql(s"INSERT INTO dll_landing.$input VALUES ('b', '2026-03-04 20:00:00', TIMESTAMP '2026-03-04 20:10:00')")
    }
  }

  /** How many times `statement` listed each input's and the dimension's log. */
  private def listings(statement: => Unit): Seq[Int] = {
    val (_, counts) = DeltaLogListings.counted(statement)
    Tables.map(counts.getOrElse(_, 0))
  }

  private def create(view: String): Unit =
    EvaluationClock.withFixedClock(T0) {
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $rows").collect()
    }

  it("lists each input's log once when EXPLAIN CREATE classifies a view over many inputs") {
    seeded
    listings {
      EvaluationClock.withFixedClock(T0) {
        sql(s"EXPLAIN CREATE MATERIALIZED VIEW dll_plan REFRESH POLICY INCREMENTAL STRICT AS $rows").collect()
      }
    } shouldBe Seq.fill(Tables.size)(1)
  }

  it("lists each input's log once before CREATE takes its locks and once after") {
    seeded
    listings(create("dll_rows")) shouldBe Seq.fill(Tables.size)(2)
    MvCatalog
      .lookup(spark, TableIdentifier("dll_rows"))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect("dll_rows", frozen(T0))
  }

  // A view the compiler maintains over an input with a change data feed of its own, so no input options are declared.
  private val feeds = "SELECT feed_name, COUNT(*) AS feeds FROM dll_dim GROUP BY feed_name"

  it("lists its input's log once when EXPLAIN CREATE classifies a view the compiler maintains") {
    seeded
    listings {
      sql(s"EXPLAIN CREATE MATERIALIZED VIEW dll_feeds_plan REFRESH POLICY INCREMENTAL AS $feeds").collect()
    } shouldBe Seq.fill(Inputs.size)(0) :+ 1
  }

  it(
    "lists its input's log once before CREATE of a view the compiler maintains takes its locks, and once after for " +
      "both its definition and the load it writes"
  ) {
    seeded
    listings {
      sql(s"CREATE MATERIALIZED VIEW dll_feeds REFRESH POLICY INCREMENTAL AS $feeds").collect()
    } shouldBe Seq.fill(Inputs.size)(0) :+ 2
    MvCatalog.lookup(spark, TableIdentifier("dll_feeds")).get.refreshTypeName should not be
      RefreshTypeCode.FullRefreshName
    assertMvCorrect("dll_feeds", feeds)
  }

  private def listed(table: String)(statement: => Unit): Int =
    DeltaLogListings.counted(statement)._2.getOrElse(table, 0)

  it("lists its input's log once after CREATE takes its locks when it analyzes the load it writes again") {
    seeded
    sql("CREATE TABLE dll_amounts (k INT, v INT) USING DELTA")
    sql("INSERT INTO dll_amounts VALUES (1, 10), (2, 20), (2, 21)")
    // The CREATE of each keeps a HAVING's columns, checks a Top-K's ordering or records a full recompute's snapshot.
    Seq(
      (
        "dll_having",
        "REFRESH POLICY INCREMENTAL",
        "SELECT k, SUM(v) AS s FROM dll_amounts GROUP BY k HAVING SUM(v) > 15"
      ),
      ("dll_top", "", "SELECT k, v FROM dll_amounts ORDER BY v DESC LIMIT 2"),
      ("dll_full", "REFRESH POLICY FULL", "SELECT k, COUNT(*) AS c FROM dll_amounts GROUP BY k")
    ).foreach { case (view, policy, query) =>
      withClue(view) {
        listed("dll_amounts")(sql(s"CREATE MATERIALIZED VIEW $view $policy AS $query").collect()) shouldBe 2
        assertMvCorrect(view, query)
      }
    }
  }

  it("pads a CHAR input and keeps both sides of a self-join apart in the load CREATE writes") {
    seeded
    sql("CREATE TABLE dll_codes (k INT, code CHAR(4)) USING DELTA")
    sql("INSERT INTO dll_codes VALUES (1, 'ab'), (2, 'cdef'), (2, 'g')")
    val paired = "SELECT a.k, a.code, b.code AS other FROM dll_codes a JOIN dll_codes b ON a.k = b.k"
    listed("dll_codes") {
      sql(s"CREATE MATERIALIZED VIEW dll_paired REFRESH POLICY INCREMENTAL AS $paired").collect()
    } shouldBe 2
    assertMvCorrect("dll_paired", paired)
  }

  it("lists each input's log once per refresh, and once more to read its new commits") {
    seeded
    create("dll_refreshed")
    Inputs.foreach { input =>
      sql(s"INSERT INTO dll_landing.$input VALUES ('c', '2026-03-05 11:00:00', TIMESTAMP '2026-03-05 11:05:00')")
    }
    val later = T0.plusSeconds(3600L)
    listings {
      EvaluationClock.withFixedClock(later)(sql("REFRESH MATERIALIZED VIEW dll_refreshed").collect())
    } shouldBe Seq.fill(Inputs.size)(2) :+ 1
    assertMvCorrect("dll_refreshed", frozen(later))
    listings {
      EvaluationClock.withFixedClock(later)(sql("REFRESH MATERIALIZED VIEW dll_refreshed").collect())
    } shouldBe Seq.fill(Tables.size)(1)
  }

  it("lists each log once more with the lookup cache, to check before it writes that it read the same tables") {
    seeded
    create("dll_cached")
    Inputs.foreach { input =>
      sql(s"INSERT INTO dll_landing.$input VALUES ('d', '2026-03-05 11:00:00', TIMESTAMP '2026-03-05 11:06:00')")
    }
    val later = T0.plusSeconds(3600L)
    spark.conf.set(FeatureGate.LookupCacheEnabledKey, "true")
    try
      listings {
        EvaluationClock.withFixedClock(later)(sql("REFRESH MATERIALIZED VIEW dll_cached").collect())
      } shouldBe Seq.fill(Inputs.size)(3) :+ 2
    finally spark.conf.set(FeatureGate.LookupCacheEnabledKey, "false")
    assertMvCorrect("dll_cached", frozen(later))
  }

  it("lists each input's log once per refresh of a view the compiler maintains, and then reads its new commits") {
    seeded
    val feeds = (0 until 4).map(i => s"dll_feed$i")
    feeds.foreach { feed =>
      sql(s"CREATE TABLE $feed (g STRING, v INT) USING DELTA")
      sql(s"INSERT INTO $feed VALUES ('a', 1), ('b', 2)")
    }
    val totals = feeds
      .map(feed => s"SELECT g, v FROM $feed")
      .mkString("SELECT g, SUM(v) AS s, COUNT(*) AS c FROM (", " UNION ALL ", ") u GROUP BY g")
    sql(s"CREATE MATERIALIZED VIEW dll_totals REFRESH POLICY INCREMENTAL AS $totals").collect()
    def refreshed(): Seq[Int] = {
      val (_, counts) = DeltaLogListings.counted(sql("REFRESH MATERIALIZED VIEW dll_totals").collect())
      feeds.map(counts.getOrElse(_, 0))
    }
    refreshed() shouldBe Seq.fill(feeds.size)(1)
    feeds.foreach(feed => sql(s"INSERT INTO $feed VALUES ('c', 3)"))
    // One look, then the change feed, whose checks read the commits the statement already loaded.
    refreshed() shouldBe Seq.fill(feeds.size)(4)
    assertMvCorrect("dll_totals", totals)
  }

  it("takes a view's table and facts from what the view reads, not from a table in the view's own folder") {
    sql("CREATE TABLE dll_read (id INT) USING DELTA")
    sql("CREATE VIEW dll_view AS SELECT id FROM dll_read")
    sql("CREATE VIEW dll_constant AS SELECT 1 AS id")
    val folder = new java.io.File(warehouseDir, "dll_folder").toURI
    spark.sql(
      s"CREATE TABLE dll_other (id INT) USING DELTA LOCATION '$folder' " +
        "TBLPROPERTIES ('spark.openivm.unique_key' = 'id')"
    )
    // A managed lakehouse keeps every entry of a schema in a folder of its own, a view too.
    val catalog = spark.sharedState.externalCatalog
    Seq("dll_view", "dll_constant").map(catalog.getTable("default", _)).foreach { view =>
      catalog.alterTable(view.copy(storage = view.storage.copy(locationUri = Some(folder))))
    }
    val name = "default.dll_view"
    val read = DeltaTableVersion.deltaLogOption(spark, "default.dll_read").map(_.dataPath)
    DeltaTableVersion.deltaLogOption(spark, name).map(_.dataPath) shouldBe read
    DeltaTableVersion.deltaLogOptions(spark, Seq(name)).get(name).map(_.dataPath) shouldBe read
    WorkloadFactsRegistry.forRefresh().discover(spark, Seq(name)).uniqueKeys shouldBe empty
    DeltaTableVersion.latestOption(spark, "default.dll_constant") shouldBe None
  }

  it("looks for commits again once a statement takes a lock") {
    seeded
    val path =
      new Path(spark.sessionState.catalog.getTableMetadata(TableIdentifier("dll_t3", Some("dll_landing"))).location)
    val log = DeltaLog.forTable(spark, path)
    // A log opened with other options is another instance, so its commit reaches `log` only through the log, as one
    // from another driver does.
    val writer = DeltaLog.forTable(spark, path, Map("fs.openivm.listing.writer" -> "other"))
    val start  = log.update().version
    StatementSnapshots {
      StatementSnapshots.latest(log).version shouldBe start
      writer.startTransaction(None, None).commit(Nil, DeltaOperations.ManualUpdate)
      StatementSnapshots.latest(log).version shouldBe start
      StatementSnapshots.locked()
      StatementSnapshots.latest(log).version shouldBe start + 1
    }
  }

  it("resolves a table the statement resolved again only once a commit of its own or a lock follows") {
    seeded
    sql("CREATE TABLE dll_moving (k INT) USING DELTA")
    sql("INSERT INTO dll_moving VALUES (1)")
    val read            = "SELECT k FROM dll_moving"
    def resolved(): Int = listed("dll_moving")(StatementSnapshots.frame(spark, read).queryExecution.analyzed)
    StatementSnapshots {
      resolved() shouldBe 1
      resolved() shouldBe 0
      sql("INSERT INTO dll_moving VALUES (2)")
      resolved() shouldBe 1
      StatementSnapshots.frame(spark, read).collect().map(_.getInt(0)).sorted shouldBe Seq(1, 2)
      resolved() shouldBe 0
      StatementSnapshots.locked()
      resolved() shouldBe 1
    }
  }
}
