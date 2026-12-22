package org.openivm.spark.commands

import java.io.File

import scala.util.Try

import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Retention, checkpoint, statistics, auto-optimize, file-size and V-Order properties cannot change the rows a
  * relation-local Delta input reads, so its view keeps refreshing incrementally across them. Any other change to
  * the read contract stops the refresh before it writes, naming the view, the input and the change. The same
  * properties are maintenance on a view's own target.
  */
class DeltaInputPropertySpec extends IvmParitySpecBase("delta-input-property") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"         -> "UTC",
    FeatureGate.StrictRepairEnabledKey   -> "false",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash        = "0123456789abcdef0123456789abcdef"
  private val Incremental = "incremental_executed"

  private def guarded(mv: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def meta(mv: String): MvMetadata =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get

  private def cursors(mv: String): Map[String, Long] =
    CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(meta(mv).name), meta(mv).sourceTables)

  private def location(table: String): String =
    spark.sessionState.catalog
      .getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier(table))
      .location
      .toString

  private def log(table: String): DeltaLog = DeltaLog.forTable(spark, location(table))

  private def query(p: String): String =
    s"SELECT d.id, d.n, l.tag FROM ${p}_driver d LEFT JOIN (SELECT id, first(tag) tag FROM ${p}_lookup GROUP BY id) l " +
      "ON d.owner = l.id"

  private def createView(p: String, mode: String, policy: String): Unit = {
    val subscribed = query(p).replace(
      s"FROM ${p}_lookup GROUP BY",
      s"FROM ${p}_lookup WITH ('changeFeedMode'='$mode','skipChangeCommits'='false') GROUP BY"
    )
    sql(
      s"CREATE MATERIALIZED VIEW ${p}_mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"$policy AS $subscribed"
    ).collect()
  }

  private def subscribe(p: String, mode: String, policy: String = ""): Unit = {
    sql(s"CREATE TABLE ${p}_driver (id INT, n INT, owner STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_driver VALUES (1, 1, 'x'), (2, 2, 'y')")
    sql(s"CREATE TABLE ${p}_lookup (id STRING, tag STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_lookup VALUES ('x', 'A'), ('y', 'B')")
    createView(p, mode, policy)
  }

  /** A property-only commit, as Fabric writes keys that OSS Delta rejects in SQL. */
  private def configure(table: DeltaLog, properties: (String, String)*): Unit = {
    val txn = table.startTransaction(None, None)
    txn.updateMetadata(txn.metadata.copy(configuration = txn.metadata.configuration ++ properties))
    txn.commit(Nil, DeltaOperations.SetTableProperties(properties.toMap))
    ()
  }

  /** Without in-commit timestamps Delta dates a commit by its log file; eight days passes the default retention. */
  private def ageCommits(table: String): Unit = {
    val aged = System.currentTimeMillis() - 8L * 24 * 60 * 60 * 1000
    new File(new File(new java.net.URI(location(table))), "_delta_log")
      .listFiles()
      .filter(file => file.isFile && !file.getName.startsWith("."))
      .foreach(file => file.setLastModified(aged) shouldBe true)
    DeltaLog.clearCache()
  }

  private def assertIncremental(p: String): Unit = {
    guarded(s"${p}_mv") shouldBe Incremental
    assertMvCorrect(s"${p}_mv", query(p))
    cursors(s"${p}_mv")(s"default.${p}_lookup") shouldBe log(s"${p}_lookup").update().version
  }

  Seq(("dip_cdf", "cdf", ""), ("dip_log", "log", ""), ("dip_strict", "cdf", "REFRESH POLICY INCREMENTAL STRICT"))
    .foreach { case (p, mode, policy) =>
      it(s"refreshes a $mode input incrementally across SQL maintenance properties ($p)") {
        subscribe(p, mode, policy)
        sql(s"UPDATE ${p}_lookup SET tag = 'C' WHERE id = 'x'")
        sql(
          s"""ALTER TABLE ${p}_lookup SET TBLPROPERTIES ('delta.deletedFileRetentionDuration'='interval 30 days',
             |'delta.logRetentionDuration'='interval 60 days', 'delta.checkpointInterval'='5',
             |'delta.autoOptimize.optimizeWrite'='true', 'delta.dataSkippingNumIndexedCols'='4')""".stripMargin
        )
        sql(s"INSERT INTO ${p}_driver VALUES (3, 3, 'x')")
        assertIncremental(p)
        sql(s"ALTER TABLE ${p}_lookup UNSET TBLPROPERTIES ('delta.autoOptimize.optimizeWrite')")
        sql(s"UPDATE ${p}_lookup SET tag = 'D' WHERE id = 'y'")
        assertIncremental(p)
      }
    }

  it("refreshes a STRICT cdf input incrementally across Fabric file-size and V-Order properties") {
    val p = "dip_fabric"
    subscribe(p, "cdf", "REFRESH POLICY INCREMENTAL STRICT")
    sql(s"UPDATE ${p}_lookup SET tag = 'C' WHERE id = 'x'")
    configure(
      log(s"${p}_lookup"),
      "delta.targetFileSize"           -> "128m",
      "delta.tuneFileSizesForRewrites" -> "true",
      "delta.parquet.vorder.enabled"   -> "true"
    )
    configure(log(s"${p}_lookup"), "delta.targetFileSize.adaptive" -> "256m")
    sql(s"INSERT INTO ${p}_lookup VALUES ('z', 'Z')")
    sql(s"INSERT INTO ${p}_driver VALUES (3, 3, 'z')")
    assertIncremental(p)
  }

  it("keeps a view's own target across Fabric file-size and V-Order properties") {
    val src   = "dip_target_src"
    val mv    = "dip_target_mv"
    val query = s"SELECT k, SUM(v) AS s, COUNT(*) AS c FROM $src GROUP BY k"
    sql(s"CREATE TABLE $src (k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES ('a', 1), ('b', 2)")
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()
    val target = DeltaLog.forTable(spark, meta(mv).location)
    configure(target, "delta.targetFileSize" -> "128m", "delta.parquet.vorder.enabled" -> "true")
    guarded(mv) shouldBe "no_pending_deltas"
    meta(mv).lastVersion shouldBe target.update().version
    sql(s"INSERT INTO $src VALUES ('a', 3), ('c', 4)")
    guarded(mv) shouldBe Incremental
    assertMvCorrect(mv, query)
  }

  it("refuses a column mapping change, naming the view, input and property, until the view is recreated") {
    val p  = "dip_mapped"
    val mv = s"${p}_mv"
    subscribe(p, "cdf")
    sql(s"UPDATE ${p}_lookup SET tag = 'C' WHERE id = 'x'")
    sql(s"""ALTER TABLE ${p}_lookup SET TBLPROPERTIES ('delta.columnMapping.mode'='name',
           |'delta.minReaderVersion'='2', 'delta.minWriterVersion'='5')""".stripMargin)
    val before = (mvDataVersion(mv), meta(mv), cursors(mv))
    (1 to 2).foreach { _ =>
      val error = intercept[IllegalArgumentException](guarded(mv)).getMessage
      error should include(s"Delta input default.${p}_lookup")
      error should include("delta.columnMapping.mode: unset -> name")
      error should include(s"DROP MATERIALIZED VIEW ${MvCommandHelper.metaName(meta(mv).name)} and CREATE it again")
      (mvDataVersion(mv), meta(mv), cursors(mv)) shouldBe before
    }
    sql(s"DROP MATERIALIZED VIEW $mv").collect()
    createView(p, "cdf", "")
    assertMvCorrect(mv, query(p))
    sql(s"UPDATE ${p}_lookup SET tag = 'D' WHERE id = 'y'")
    sql(s"INSERT INTO ${p}_driver VALUES (3, 3, 'y')")
    assertIncremental(p)
  }

  it("refuses a STRICT lookup change older than the default retention until the input's retention is raised") {
    val p  = "dip_aged"
    val mv = s"${p}_mv"
    val start = {
      subscribe(p, "cdf", "REFRESH POLICY INCREMENTAL STRICT")
      log(s"${p}_lookup").update().version
    }
    sql(s"UPDATE ${p}_lookup SET tag = 'C' WHERE id = 'x'")
    ageCommits(s"${p}_lookup")
    // Delta reads the latest version at any age, so a newer commit leaves the update behind it.
    sql(s"INSERT INTO ${p}_lookup VALUES ('z', 'Z')")
    sql(s"INSERT INTO ${p}_driver VALUES (3, 3, 'z')")
    def feedReadable: Boolean = Try(
      spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", start + 1L)
        .table(s"${p}_lookup")
        .collect()
    ).isSuccess
    // Delta 4.1 and later refuse a change feed that starts past the deleted-file retention.
    val refused = !feedReadable
    refused shouldBe spark.version.startsWith("4.")
    if (refused) {
      val before = (mvDataVersion(mv), meta(mv), cursors(mv))
      intercept[Exception](guarded(mv)).getMessage should include(
        "DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION"
      )
      (mvDataVersion(mv), meta(mv), cursors(mv)) shouldBe before
    }
    sql(s"ALTER TABLE ${p}_lookup SET TBLPROPERTIES ('delta.deletedFileRetentionDuration'='interval 30 days')")
    feedReadable shouldBe true
    assertIncremental(p)
  }
}
