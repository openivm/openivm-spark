package org.openivm.spark.commands

import java.time.Instant
import java.io.{OutputStream, PrintStream}

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{AppendStateTargetIndexStore, FeatureGate, MvCatalog}
import org.openivm.spark.common.rocksdb.OpenIvmRocksDBRegistry
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ClockRankingTargetIndexSpec extends IvmParitySpecBase("clock-ranking-target-index") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                             -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                      -> "false",
    FeatureGate.DeltaAutoCompactKey                           -> "false",
    FeatureGate.AppendStateEnabledKey                         -> "true",
    "spark.databricks.delta.stats.collect"                    -> "true",
    "spark.databricks.delta.merge.deletionVectors.persistent" -> "true",
    "spark.openivm.delta.enableDeletionVectors"               -> "true",
    "spark.sql.session.timeZone"                              -> "UTC"
  )

  private val hash    = "6a04bb612fb84d4d817634d86400e195"
  private val anchor  = Instant.parse("2026-11-15T12:00:00Z")
  private val options = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"

  private def at[A](day: Int)(body: => A): A =
    EvaluationClock.withFixedClock(anchor.plusSeconds(day * 86400L))(body)

  private def query(source: String, suffix: String = ""): String =
    s"SELECT k,id,event_date FROM (SELECT *, ROW_NUMBER() OVER " +
      s"(PARTITION BY k ORDER BY id DESC, struct(*)) AS rn FROM $source $options " +
      s"WHERE event_date >= date_sub(current_date(),90)) r WHERE rn=1 $suffix"

  private def expected(definition: String, day: Int): String =
    definition
      .replace(options, "")
      .replace("current_date()", s"DATE '${anchor.plusSeconds(day * 86400L).toString.take(10)}'")

  private def create(view: String, definition: String): Unit = at(0) {
    sql(
      s"CREATE MATERIALIZED VIEW $view " +
        s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $definition"
    ).collect()
  }

  private def refresh(view: String, definition: String, day: Int): Unit = {
    val before = mvDataVersion(view)
    val receipt = at(day) {
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    }
    Set("incremental_executed", "no_pending_deltas") should contain(receipt.getAs[String]("outcome"))
    assertMvCorrect(view, expected(definition, day))
    assertFeed(view, before)
  }

  private def assertFeed(view: String, before: Long): Unit = {
    val after = mvDataVersion(view)
    after should be <= before + 1L
    if (after > before) {
      val location            = mvDataLocation(view)
      def rows(version: Long) = spark.read.format("delta").option("versionAsOf", version).load(location)
      val columns             = rows(after).columns.map(c => s"`$c`").toSeq
      val feed = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", after)
        .option("endingVersion", after)
        .load(location)
      def side(kinds: String*) = feed.where(feed("_change_type").isin(kinds: _*)).selectExpr(columns: _*)
      val left                 = rows(before).selectExpr(columns: _*).unionAll(side("insert", "update_postimage"))
      val right                = rows(after).selectExpr(columns: _*).unionAll(side("delete", "update_preimage"))
      left.exceptAll(right).count() shouldBe 0L
      right.exceptAll(left).count() shouldBe 0L
    }
  }

  private def seedIndex(view: String, keys: Seq[String] = Seq("k")): Unit =
    sql(
      s"ALTER MATERIALIZED VIEW $view REBUILD APPEND STATE INDEX FOR KEYS (${keys.mkString(",")}) ORDER BY event_date"
    )
      .collect()

  private def assertIndexAdvanced(view: String, definition: String, keys: Seq[String] = Seq("k")): Unit = {
    val location = mvDataLocation(view)
    val head     = DeltaLog.forTable(spark, location).update()
    AppendStateTargetIndex
      .lookupAt(
        spark,
        MvCommandHelper.metaName(TableIdentifier(view, None)),
        location,
        head,
        sql(expected(definition, 0)).schema,
        keys,
        Seq.empty,
        Some("event_date")
      )
      .isDefined shouldBe true
  }

  private def source(name: String): Unit =
    sql(
      s"CREATE TABLE $name USING DELTA PARTITIONED BY (event_date) AS " +
        "SELECT CAST(id AS BIGINT) AS k, CAST(id AS BIGINT) AS id, DATE '2026-11-15' AS event_date FROM range(128)"
    ).collect()

  it("promotes eligible runner-ups for expired and late backdated winners, including NULL keys") {
    val name = "crti_runner_src"
    val view = "crti_runner_mv"
    source(name)
    sql(
      s"INSERT INTO $name VALUES (0,1000,DATE '2026-08-17')," +
        "(NULL,1001,DATE '2026-08-17'),(NULL,1,DATE '2026-11-15')"
    ).collect()
    val definition = query(name)
    create(view, definition)
    seedIndex(view)
    refresh(view, definition, 1)
    assertIndexAdvanced(view, definition)
    OpenIvmRocksDBRegistry.closeAll()
    sql(s"INSERT INTO $name VALUES (0,2000,DATE '2026-08-18')").collect()
    refresh(view, definition, 1)
    assertIndexAdvanced(view, definition)
    refresh(view, definition, 2)
    assertIndexAdvanced(view, definition)
  }

  it("keeps the existing repair path when a clock-only refresh has no complete target cache") {
    val name = "crti_cold_src"
    val view = "crti_cold_mv"
    source(name)
    sql(s"INSERT INTO $name VALUES (0,1000,DATE '2026-08-17')").collect()
    val definition = query(name)
    create(view, definition)
    refresh(view, definition, 1)
    AppendStateTargetIndexStore
      .manifest(spark, MvCommandHelper.metaName(TableIdentifier(view, None)))
      .isEmpty shouldBe true
  }

  it("reuses changed composite keys with reordered outputs, NULLs and new partitions") {
    val name = "crti_composite_src"
    val view = "crti_composite_mv"
    sql(
      s"CREATE TABLE $name USING DELTA AS SELECT CAST(id%2 AS INT) AS g, CAST(id AS STRING) AS k," +
        "id, DATE '2026-11-15' AS event_date FROM range(128)"
    ).collect()
    val definition =
      s"SELECT k,id,g,event_date FROM (SELECT *, ROW_NUMBER() OVER " +
        s"(PARTITION BY g,k ORDER BY id DESC, struct(*)) AS rn FROM $name $options " +
        "WHERE event_date >= date_sub(current_date(),90)) r WHERE rn=1"
    create(view, definition)
    seedIndex(view, Seq("g", "k"))
    sql(
      s"INSERT INTO $name VALUES (1,'1',1000,DATE '2026-11-15')," +
        "(NULL,'x',1001,DATE '2026-11-15'),(0,NULL,1002,DATE '2026-11-15')," +
        "(NULL,NULL,1003,DATE '2026-11-15')"
    ).collect()
    refresh(view, definition, 0)
    assertIndexAdvanced(view, definition, Seq("g", "k"))
  }

  it("seeds through SQL without consuming pending input or advancing the clock") {
    val name = "crti_maintenance_src"
    val view = "crti_maintenance_mv"
    source(name)
    sql(s"INSERT INTO $name VALUES (0,1000,DATE '2026-08-17')").collect()
    val definition = query(name)
    create(view, definition)
    val identifier = TableIdentifier(view, None)
    val before     = MvCatalog.lookup(spark, identifier).get
    val version    = mvDataVersion(view)
    sql(s"INSERT INTO $name VALUES (1,2000,DATE '2026-11-15')").collect()
    at(2) { seedIndex(view) }
    MvCatalog.lookup(spark, identifier).get shouldBe before
    mvDataVersion(view) shouldBe version
    refresh(view, definition, 1)
    assertIndexAdvanced(view, definition)
  }

  it("keeps accepted runner-ups across skipped deletes and scoped source maintenance") {
    val name = "crti_skip_src"
    val view = "crti_skip_mv"
    source(name)
    sql(s"INSERT INTO $name VALUES (0,1000,DATE '2026-08-17')").collect()
    val definition = query(name)
    create(view, definition)
    seedIndex(view)
    val oracle = sql(expected(definition, 1)).localCheckpoint(eager = true)
    oracle.createOrReplaceTempView("crti_skip_expected")
    val before = mvDataVersion(view)
    try {
      sql(s"DELETE FROM $name WHERE id=0").collect()
      sql(s"OPTIMIZE $name WHERE event_date = DATE '2026-11-15'").collect()
      val quiet = new PrintStream(OutputStream.nullOutputStream())
      try Console.withOut(quiet) { sql(s"VACUUM $name RETAIN 168 HOURS").collect() }
      finally quiet.close()
      at(1) {
        sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect()
      }
      assertMvCorrect(view, "SELECT * FROM crti_skip_expected")
      assertFeed(view, before)
    } finally {
      spark.catalog.dropTempView("crti_skip_expected")
      oracle.unpersist()
    }
  }

  it("does not infer absent partitions from a target filtered after ranking") {
    val name = "crti_hidden_src"
    val view = "crti_hidden_mv"
    sql(
      s"CREATE TABLE $name USING DELTA AS SELECT CAST(id AS BIGINT) AS k, CAST(id AS BIGINT) AS id," +
        "DATE '2026-11-15' AS event_date, 'visible' AS status FROM range(128)"
    ).collect()
    sql(s"INSERT INTO $name VALUES (0,1000,DATE '2026-08-17','hidden')").collect()
    val definition = query(name, "AND status='visible'")
    create(view, definition)
    seedIndex(view)
    refresh(view, definition, 1)
  }

  it("adopts an indexed expiry after interrupted finalization without a second target write") {
    val name = "crti_recover_src"
    val view = "crti_recover_mv"
    source(name)
    sql(s"INSERT INTO $name VALUES (0,1000,DATE '2026-08-17'),(1,1001,DATE '2026-08-18')").collect()
    val definition = query(name)
    create(view, definition)
    seedIndex(view)
    val before = mvDataVersion(view)
    intercept[IllegalStateException] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("indexed expiry stopped")) {
        at(1) {
          sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect()
        }
      }
    }
    val log       = DeltaLog.forTable(spark, mvDataLocation(view))
    val published = log.update().version
    OpenIvmRocksDBRegistry.closeAll()
    at(1) {
      spark.newSession().sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect()
    }
    log.update().version shouldBe published
    assertMvCorrect(view, expected(definition, 1))
    assertFeed(view, before)
    refresh(view, definition, 2)
    assertIndexAdvanced(view, definition)
  }
}
