package org.openivm.spark.commands

import java.util.concurrent.atomic.AtomicLong

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A refresh of a view that declares a unique key checks the key on the rows it is about to publish. When it starts
  * from rows a check last proved unique, it counts only the keys of the rows it wrote, which Delta's file statistics
  * narrow to the files that can hold them, and still refuses any row that repeats a key.
  */
class UniqueKeyWrittenCheckCdfSpec extends IvmParitySpecBase("unique-key-written-check") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey          -> "true",
    FeatureGate.StateSyncAsyncEnabledKey   -> "false",
    "spark.databricks.delta.stats.collect" -> "true"
  )

  private val hash      = "0123456789abcdef0123456789abcdef"
  private val Violation = "MATERIALIZED_VIEW_UNIQUE_KEY_VIOLATED"

  private def query(prefix: String): String = s"SELECT id AS dim_key, name, grp FROM ${prefix}_src"

  /** A view keyed on `dim_key` over a source of `rows` rows. */
  private def keyed(prefix: String, rows: Int): String = {
    sql(s"CREATE TABLE ${prefix}_src (id BIGINT, name STRING, grp INT) USING DELTA")
    sql(
      s"INSERT INTO ${prefix}_src SELECT id, CONCAT('n', CAST(id AS STRING)), CAST(id % 7 AS INT) " +
        s"FROM range(1, ${rows + 1})"
    )
    val view     = s"${prefix}_v"
    val declared = """'openivm.contract.uniqueKey'='["dim_key"]'"""
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash', " +
        s"$declared) REFRESH POLICY INCREMENTAL STRICT AS ${query(prefix)}"
    )
    view
  }

  /** Refreshes `view` and returns the scope of its key check. */
  private def refresh(view: String): String = {
    val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    receipt.getAs[String]("outcome") shouldBe "incremental_executed"
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == receipt.getAs[String]("refresh_id"))
      .find(_.stepName == "unique_key_check")
      .map(_.detail.stripPrefix("scope="))
      .getOrElse(fail(s"$view recorded no unique key check"))
  }

  /** The rows the tasks of `body` read from files. */
  private def rowsRead(body: => Unit): Long = {
    val sc   = spark.sparkContext
    val rows = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
        Option(event.taskMetrics).foreach(metrics => rows.addAndGet(metrics.inputMetrics.recordsRead))
    }
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      body
      OpenIvmCostCountBus.drain(sc)
      rows.get()
    } finally sc.removeSparkListener(listener)
  }

  private def stored(view: String): Set[Row] = spark.table(view).collect().toSet

  it("counts only the keys a refresh wrote once a check proved the rows it starts from, reading a few rows") {
    val view = keyed("ukw_a", 4000)
    sql("INSERT INTO ukw_a_src VALUES (4001, 'n4001', 1)")
    refresh(view) shouldBe "full"
    sql("INSERT INTO ukw_a_src VALUES (4002, 'n4002', 2)")
    var scope = ""
    val read  = rowsRead { scope = refresh(view) }
    scope shouldBe "written;files=1;rows=1"
    withClue(s"rows read by a one-row refresh of a 4002-row view: ")(read should be < 1000L)
    // OPTIMIZE keeps the rows the last check proved, and the rows the last refresh proved its definition gives.
    spark.sql(s"OPTIMIZE delta.`${mvDataLocation(view)}`").collect()
    sql("INSERT INTO ukw_a_src VALUES (4003, 'n4003', 3)")
    val optimized = rowsRead { scope = refresh(view) }
    scope shouldBe "written;files=1;rows=1"
    withClue(s"rows read by a one-row refresh after OPTIMIZE: ")(optimized should be < 1000L)
    assertMvCorrect(view, query("ukw_a"))
  }

  it("refuses a written key that an earlier row holds, publishing nothing, and counts written keys after") {
    val view = keyed("ukw_b", 4000)
    sql("INSERT INTO ukw_b_src VALUES (4001, 'n4001', 1)")
    refresh(view) shouldBe "full"
    val before = stored(view)
    sql("INSERT INTO ukw_b_src VALUES (5, 'again', 1)")
    val error = intercept[AnalysisException](refresh(view))
    error.getMessage should include(s"$Violation: `ukw_b_v` declares the unique key (dim_key)")
    error.getMessage should include("2 of its rows share the value (5)")
    stored(view) shouldBe before
    // A refresh while the input still repeats the key is refused the same way.
    sql("INSERT INTO ukw_b_src VALUES (4002, 'n4002', 2)")
    intercept[AnalysisException](refresh(view)).getMessage should include(Violation)
    stored(view) shouldBe before
    sql("DELETE FROM ukw_b_src WHERE name = 'again'")
    sql("INSERT INTO ukw_b_src VALUES (4003, 'n4003', 3)")
    // The refused refreshes' RESTOREs returned to the rows the last check proved, which the last refresh also proved
    // its definition gives, so the next refresh reads only what it writes.
    var scope = ""
    val read  = rowsRead { scope = refresh(view) }
    scope should startWith("written;")
    withClue("rows read by the refresh after two refused ones: ")(read should be < 1000L)
    assertMvCorrect(view, query("ukw_b"))
  }

  it("refuses written rows that repeat a new key between them") {
    val view = keyed("ukw_c", 100)
    sql("INSERT INTO ukw_c_src VALUES (101, 'n101', 1)")
    refresh(view) shouldBe "full"
    val before = stored(view)
    sql("INSERT INTO ukw_c_src VALUES (200, 'x', 1), (200, 'y', 2)")
    intercept[AnalysisException](refresh(view)).getMessage should include("2 of its rows share the value (200)")
    stored(view) shouldBe before
  }

  it("checks every row when its record of the last check doesn't prove the rows a refresh starts from") {
    val view = keyed("ukw_d", 4000)
    sql("INSERT INTO ukw_d_src VALUES (4001, 'n4001', 1)")
    refresh(view) shouldBe "full"
    sql("INSERT INTO ukw_d_src VALUES (4002, 'n4002', 2)")
    refresh(view) shouldBe "written;files=1;rows=1"
    // A record of a check on the view's first version, whose rows the refreshes since changed.
    val name  = spark.sessionState.sqlParser.parseTableIdentifier(view)
    val meta  = MvCatalog.lookupStored(spark, name).getOrElse(fail(s"$view is not registered"))
    val first = DeltaLog.forTable(spark, mvDataLocation(view)).getSnapshotAt(0L)
    MvCatalog.updateProperties(
      spark,
      meta.name,
      meta.properties + (MvColumnContract.UniqueKeyCheckedProperty -> MvColumnContract.checkedAt(Seq("dim_key"), first))
    )
    sql("INSERT INTO ukw_d_src VALUES (4003, 'n4003', 3)")
    refresh(view) shouldBe "full"
    sql("INSERT INTO ukw_d_src VALUES (4004, 'n4004', 4)")
    refresh(view) shouldBe "written;files=1;rows=1"
    assertMvCorrect(view, query("ukw_d"))
  }

  it("reads no row of a refresh that only deletes rows") {
    val view = keyed("ukw_e", 4000)
    sql("INSERT INTO ukw_e_src VALUES (4001, 'n4001', 1)")
    refresh(view) shouldBe "full"
    sql("DELETE FROM ukw_e_src WHERE id IN (7, 8)")
    refresh(view) shouldBe "written;files=0"
    assertMvCorrect(view, query("ukw_e"))
    sql("INSERT INTO ukw_e_src VALUES (4002, 'n4002', 2)")
    refresh(view) shouldBe "written;files=1;rows=1"
    assertMvCorrect(view, query("ukw_e"))
  }
}
