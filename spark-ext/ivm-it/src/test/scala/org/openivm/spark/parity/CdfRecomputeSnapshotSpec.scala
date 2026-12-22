package org.openivm.spark.parity

import java.io.File

import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.{CommandConcurrencyInjection, MaterializedViewLifecycle, SimulatedReplaceCrash}
import org.openivm.spark.common.{CdfWatermarkCatalog, ChangeWatermark, DeltaCommitClassifier, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A source commit that lands during CDF refresh must be applied exactly once. */
class CdfRecomputeSnapshotSpec extends IvmParitySpecBase("cdf-recompute-snapshot") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private def body(src: String): String = s"SELECT k, SUM(v) AS total, COUNT(*) AS n FROM $src GROUP BY k"

  private def create(src: String, mv: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL AS ${body(src)}")

  private def refreshWithConcurrentCommit(mv: String, src: String): Unit = {
    var fired = false
    CommandConcurrencyInjection.withAfterRefreshCollect {
      if (!fired) {
        fired = true
        sql(s"INSERT INTO $src VALUES (1, 100)")
      }
    }(refreshMv(mv))
    fired shouldBe true
    assertMvCorrect(mv, body(src))
    sql(s"INSERT INTO $src VALUES (2, 7)")
    refreshMv(mv)
    assertMvCorrect(mv, body(src))
  }

  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  private def metadata(mv: String) =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get

  private def guarded(mv: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def versions(mv: String): Map[String, Long] =
    metadata(mv).sourceTables.map(s => s -> DeltaCommitClassifier.latestVersion(spark, s)).toMap

  private def assertCut(mv: String, query: String, cut: Map[String, Long], quiet: Set[String] = Set.empty): Unit = {
    assertMvCorrect(mv, query)
    metadata(mv).changeWatermarks shouldBe cut.map { case (s, v) => s -> ChangeWatermark.DeltaVersion(v) }
    // An untouched CREATE baseline need not have a secondary CDF cursor.
    CdfWatermarkCatalog.getAll(spark, mv, cut.keys.toSeq) shouldBe (cut -- quiet)
  }

  it("joins at the collected cut when a quiet lookup commits after collection") {
    val mv   = "crs_joined"
    val body = "SELECT o.id, c.region FROM crs_orders o JOIN default.crs_customers c ON o.customer_id = c.customer_id"
    sql("CREATE TABLE crs_orders (id INT, customer_id INT) USING DELTA")
    sql("CREATE TABLE crs_customers (customer_id INT, region STRING) USING DELTA")
    sql("INSERT INTO crs_orders VALUES (1, 1)")
    sql("INSERT INTO crs_customers VALUES (1, 'east')")
    sql(s"CREATE MATERIALIZED VIEW $mv $strict AS $body")
    sql("INSERT INTO crs_orders VALUES (2, 2)")
    val collected = versions(mv)
    CommandConcurrencyInjection.withAfterRefreshCollect {
      sql("INSERT INTO crs_customers VALUES (2, 'west')").collect()
    }(guarded(mv)) shouldBe "incremental_executed"
    assertCut(mv, "SELECT 1 AS id, 'east' AS region", collected, Set("default.crs_customers"))

    val latest = versions(mv)
    latest should not be collected
    guarded(mv) shouldBe "incremental_executed"
    assertCut(mv, body, latest)
    val written = mvDataVersion(mv)
    guarded(mv) shouldBe "no_pending_deltas"
    assertCut(mv, body, latest)
    mvDataVersion(mv) shouldBe written
  }

  it("groups at the collected cut when both managed inputs changed before a late Delta backing write") {
    val mv     = "crs_grouped"
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE crs_sales (k INT, amount INT) USING DELTA")
    sql("CREATE TABLE crs_areas (k INT, region STRING, tier INT) USING DELTA")
    sql("INSERT INTO crs_sales VALUES (1, 10)")
    sql("INSERT INTO crs_areas VALUES (1, 'east', 1)")
    sql(s"CREATE MATERIALIZED VIEW crs_peaks $policy AS SELECT k, MAX(amount) AS amount FROM crs_sales GROUP BY k")
    sql(s"CREATE MATERIALIZED VIEW crs_labels $policy AS SELECT * FROM crs_areas")
    def grouped(labels: String) =
      s"""SELECT l.region, COUNT(*) AS n, MAX(p.amount) AS peak, MAX(l.tier) AS top_tier
         |FROM default.crs_peaks p INNER JOIN default.$labels l ON p.k = l.k GROUP BY l.region""".stripMargin
    val query = grouped("crs_labels")
    sql(s"CREATE MATERIALIZED VIEW $mv $strict AS $query")
    sql("INSERT INTO crs_sales VALUES (2, 20), (3, 30)")
    sql("INSERT INTO crs_areas VALUES (2, 'west', 2)")
    refreshMv("crs_peaks")
    refreshMv("crs_labels")
    metadata("crs_peaks").usesBackingDataTable shouldBe true
    val collected = versions(mv)
    // The child holds both upstream read locks. This synthetic backing write is not
    // a published upstream refresh; only the already collected child cut is under test.
    val path = mvDataLocation("crs_labels")
    CommandConcurrencyInjection.withAfterRefreshCollect {
      sql(s"INSERT INTO delta.`$path` VALUES (3, 'west', 3)").collect()
    }(guarded(mv)) shouldBe "incremental_executed"
    versions(mv) should not be collected
    assertCut(mv, grouped("crs_areas"), collected)
  }

  Seq(false, true).foreach { lower =>
    it(s"refuses ADVANCE if a live CDF lookup changed identity at a quiet version (rewound: $lower)") {
      val mv             = s"crs_advance_$lower"
      val fact           = s"${mv}_fact"
      val dim            = s"${mv}_dim"
      def query(v: Long) = s"SELECT f.id, d.label FROM $fact VERSION AS OF $v f JOIN $dim d ON f.id=d.id"
      sql(s"CREATE TABLE $fact (id INT) USING DELTA")
      sql(s"INSERT INTO $fact VALUES (1)")
      sql(s"CREATE TABLE $dim (id INT, label STRING) USING DELTA")
      sql(s"INSERT INTO $dim VALUES (1,'old')")
      if (lower) sql(s"INSERT INTO $dim VALUES (9,'unused')")
      sql(s"CREATE MATERIALIZED VIEW $mv AS ${query(1)}")
      sql(s"INSERT INTO $fact VALUES (2)")
      def state = {
        val meta = metadata(mv)
        (meta, mvDataVersion(mv), CdfWatermarkCatalog.getAll(spark, mv, meta.sourceTables))
      }
      val before = state
      sql(s"DROP TABLE $dim")
      sql(s"CREATE TABLE $dim (id INT, label STRING) USING DELTA")
      sql(s"INSERT INTO $dim VALUES (1,'new'),(2,'also')")
      val advance = s"ALTER MATERIALIZED VIEW $mv ADVANCE SOURCE VERSIONS ($fact = 2)"
      intercept[IllegalStateException](sql(advance).collect()).getMessage should include(
        "run REFRESH MATERIALIZED VIEW first"
      )
      state shouldBe before
      assertMvCorrect(mv, "SELECT 1 AS id, 'old' AS label")
      refreshMv(mv)
      assertMvCorrect(mv, query(1))
      sql(advance).collect()
      assertMvCorrect(mv, query(2))
    }
  }

  it("refuses a lookup rebound after collection before changing the view or its cursors") {
    val mv = "crs_guard"
    sql("CREATE TABLE crs_left USING DELTA AS SELECT 1 AS k")
    sql("CREATE TABLE crs_right USING DELTA AS SELECT 1 AS k, 'old' AS label")
    sql(
      s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL AS " +
        "SELECT l.k, r.label FROM crs_left l JOIN crs_right r ON l.k = r.k"
    )
    def state = (
      mvDataVersion(mv),
      metadata(mv).changeWatermarks,
      CdfWatermarkCatalog.getAll(spark, mv, metadata(mv).sourceTables)
    )
    val before = state
    sql("INSERT INTO crs_left VALUES (1)")
    val error = intercept[IllegalArgumentException] {
      CommandConcurrencyInjection.withAfterRefreshCollect {
        sql("DROP TABLE crs_right")
        sql("CREATE TABLE crs_right USING DELTA AS SELECT 1 AS k, 'new' AS label")
      }(refreshMv(mv))
    }
    error.getMessage should include("changed physical identity after collection")
    state shouldBe before
    assertMvCorrect(mv, "SELECT 1 AS k, 'old' AS label")
  }

  it("recomputes after change-feed loss without re-applying a commit made during the refresh") {
    val src = "crs_log_src"
    val mv  = "crs_log_mv"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA TBLPROPERTIES ('delta.checkpointInterval' = '2')")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20)")
    create(src, mv)
    sql(s"INSERT INTO $src VALUES (1, 1)")
    sql(s"INSERT INTO $src VALUES (3, 30)")
    sql(s"INSERT INTO $src VALUES (2, 2)")
    val latest = DeltaCommitClassifier.latestVersion(spark, s"default.$src")
    latest % 2L shouldBe 0L
    val location  = spark.sessionState.catalog.getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier(src))
    val Versioned = """^(\d{20})\..*""".r
    new File(new File(location.location), "_delta_log").listFiles().toSeq.foreach { file =>
      file.getName match {
        case Versioned(version) if version.toLong < latest => file.delete() shouldBe true
        case _                                             =>
      }
    }
    DeltaLog.clearCache()
    refreshWithConcurrentCommit(mv, src)
  }

  it("recomputes a replaced source without re-applying a commit made during the refresh") {
    val src = "crs_replace_src"
    val mv  = "crs_replace_mv"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20)")
    create(src, mv)
    sql(s"INSERT OVERWRITE TABLE $src VALUES (1, 5), (3, 30)")
    refreshWithConcurrentCommit(mv, src)
  }

  it("reads a redefinition over a re-created source from its own load cut") {
    def scenario(tag: String, projection: Boolean, outcome: String): Unit = {
      val src = s"crs_cut_${tag}_src"
      val mv  = s"crs_cut_${tag}_mv"
      val old = if (projection) s"SELECT k, v FROM $src" else body(src)
      val next =
        if (projection) s"SELECT k, v AS amount FROM $src"
        else s"SELECT k, COUNT(*) AS cnt, SUM(v) AS sum_v FROM $src GROUP BY k"
      def load(values: Range): Unit = values.foreach(i => sql(s"INSERT INTO $src VALUES (${i % 3}, $i)"))
      def consumed(): Map[String, Long] = {
        val meta = metadata(mv)
        CdfWatermarkCatalog.getAll(spark, meta.name.unquotedString, meta.sourceTables)
      }
      sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
      load(1 to 2)
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL AS $old")
      load(3 to 8)
      refreshMv(mv)
      val before = consumed()
      before.values.toSeq shouldBe Seq(8L)
      if (outcome != "rolled back") {
        sql(s"DROP TABLE $src")
        sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
        load(11 to 12)
      }
      val replace = s"CREATE OR REPLACE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL AS $next"
      if (outcome == "published") sql(replace).collect()
      else {
        val failure = intercept[Exception] {
          CommandConcurrencyInjection.withReplaceSwapPoint { committed =>
            if (committed == (outcome == "recovered")) throw new SimulatedReplaceCrash
          }(sql(replace).collect())
        }
        val causes = Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null)
        causes.exists(_.isInstanceOf[SimulatedReplaceCrash]) shouldBe true
      }
      if (outcome == "rolled back") {
        refreshMv(mv)
        consumed() shouldBe before
      }
      // The re-created source commits below, then past, the version the old definition consumed.
      for (batch <- Seq(13 to 14, 15 to 21)) {
        load(batch)
        refreshMv(mv)
        assertMvCorrect(mv, if (outcome == "rolled back") old else next)
      }
    }
    scenario("agg", projection = false, "published")
    scenario("proj", projection = true, "published")
    scenario("recovered", projection = false, "recovered")
    scenario("rolled", projection = false, "rolled back")
    try {
      restartSpark(extraSparkConf + (FeatureGate.CatalogBackendKey -> "delta"))
      scenario("delta", projection = false, "published")
    } finally restartSpark(extraSparkConf)
  }
}
