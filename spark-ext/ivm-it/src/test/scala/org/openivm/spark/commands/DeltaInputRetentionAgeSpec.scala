package org.openivm.spark.commands

import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class DeltaInputRetentionAgeSpec
    extends IvmParitySpecBase("delta-input-retention-age")
    with CdfMode
    with CdfAgeFixture {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"         -> "UTC",
    FeatureGate.StrictRepairEnabledKey   -> "false",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash        = "0123456789abcdef0123456789abcdef"
  private val Incremental = "incremental_executed"

  private def guarded(mv: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> Option(row.getAs[String]("reason")).getOrElse("")
  }

  private def meta(mv: String): MvMetadata =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get

  private def cursors(mv: String): Map[String, Long] =
    CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(meta(mv).name), meta(mv).sourceTables)

  private def latest(table: String): Long = DeltaLog.forTable(spark, location(table)).update().version

  private def location(table: String): String =
    spark.sessionState.catalog
      .getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier(table))
      .location
      .toString

  private def lookupQuery(p: String): String =
    s"SELECT d.id, d.n, l.tag FROM ${p}_driver d LEFT JOIN (SELECT id, first(tag) tag FROM ${p}_lookup GROUP BY id) l " +
      "ON d.owner = l.id"

  /** A view whose lookup input reads `mode`, with an unread lookup change past the retention. Returns its start. */
  private def expiredLookup(p: String, mode: String, policy: String, lookupProperties: String = ""): Long = {
    sql(s"CREATE TABLE ${p}_driver (id INT, n INT, owner STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_driver VALUES (1, 1, 'x'), (2, 2, 'y')")
    sql(s"CREATE TABLE ${p}_lookup (id STRING, tag STRING) USING DELTA$lookupProperties")
    sql(s"INSERT INTO ${p}_lookup VALUES ('x', 'A'), ('y', 'B')")
    val subscribed = lookupQuery(p).replace(
      s"FROM ${p}_lookup GROUP BY",
      s"FROM ${p}_lookup WITH ('changeFeedMode'='$mode','skipChangeCommits'='false') GROUP BY"
    )
    sql(
      s"CREATE MATERIALIZED VIEW ${p}_mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"$policy AS $subscribed"
    ).collect()
    val start = latest(s"${p}_lookup")
    sql(s"UPDATE ${p}_lookup SET tag = 'C' WHERE id = 'x'")
    ageCommits(s"${p}_lookup")
    sql(s"INSERT INTO ${p}_lookup VALUES ('z', 'Z')")
    start
  }

  /** The next driver and lookup changes start inside the retention, so the refresh reads only them. */
  private def assertIncrementalResumes(p: String): Unit = {
    sql(s"INSERT INTO ${p}_driver VALUES (3, 3, 'z')")
    sql(s"UPDATE ${p}_lookup SET tag = 'Y' WHERE id = 'y'")
    sql(s"INSERT INTO ${p}_lookup VALUES ('w', 'W')")
    guarded(s"${p}_mv")._1 shouldBe Incremental
    assertMvCorrect(s"${p}_mv", lookupQuery(p))
    cursors(s"${p}_mv")(s"default.${p}_lookup") shouldBe latest(s"${p}_lookup")
  }

  Seq("AUTO", "INCREMENTAL STRICT").foreach { policy =>
    it(s"keeps the $policy lookup incremental after a pending UPDATE passes retention") {
      val p     = if (policy == "AUTO") "dira_auto" else "dira_strict"
      val start = expiredLookup(p, "cdf", s"REFRESH POLICY $policy")
      checkNativeReader(s"${p}_lookup", start + 1L)
      guarded(s"${p}_mv")._1 shouldBe Incremental
      assertMvCorrect(s"${p}_mv", lookupQuery(p))
      cursors(s"${p}_mv")(s"default.${p}_lookup") shouldBe latest(s"${p}_lookup")
      assertIncrementalResumes(p)
    }
  }

  it("stages only accepted changes across a skipped update after retention") {
    sql("CREATE TABLE dira_retained (id INT, tag STRING) USING DELTA")
    sql("INSERT INTO dira_retained VALUES (1, 'before')")
    sql(
      s"CREATE MATERIALIZED VIEW dira_skip TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        "REFRESH POLICY INCREMENTAL STRICT AS SELECT id, tag FROM dira_retained " +
        "WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')"
    )
    sql("INSERT INTO dira_retained VALUES (2, 'two')")
    sql("UPDATE dira_retained SET tag='after' WHERE id=1")
    ageCommits("dira_retained")
    sql("INSERT INTO dira_retained VALUES (3, 'three')")
    guarded("dira_skip")._1 shouldBe Incremental
    assertMvCorrect("dira_skip", "SELECT * FROM VALUES (1, 'before'), (2, 'two'), (3, 'three') AS t(id, tag)")
    cursors("dira_skip")("default.dira_retained") shouldBe latest("dira_retained")
  }

  it("keeps log inputs and longer source retentions incremental") {
    Seq(
      ("dira_log", "log", ""),
      ("dira_long", "cdf", " TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 30 days')")
    ).foreach { case (p, mode, properties) =>
      expiredLookup(p, mode, "REFRESH POLICY INCREMENTAL STRICT", properties)
      guarded(s"${p}_mv")._1 shouldBe Incremental
      assertMvCorrect(s"${p}_mv", lookupQuery(p))
      cursors(s"${p}_mv")(s"default.${p}_lookup") shouldBe latest(s"${p}_lookup")
    }
  }

  Seq("AUTO", "INCREMENTAL STRICT").foreach { policy =>
    it(s"keeps the $policy byte-exact projection incremental past retention") {
      val p = if (policy == "AUTO") "dira_proj_auto" else "dira_proj"
      sql(s"CREATE TABLE ${p}_src (id INT, k STRING) USING DELTA")
      sql(s"INSERT INTO ${p}_src VALUES (1, 'a'), (2, 'b')")
      sql(
        s"CREATE MATERIALIZED VIEW ${p}_mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY $policy AS SELECT id, k FROM ${p}_src " +
          "WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"
      ).collect()
      sql(s"UPDATE ${p}_src SET k = 'c' WHERE id = 2")
      ageCommits(s"${p}_src")
      sql(s"INSERT INTO ${p}_src VALUES (3, 'd')")

      guarded(s"${p}_mv")._1 shouldBe Incremental
      assertMvCorrect(s"${p}_mv", s"SELECT id, k FROM ${p}_src")
      cursors(s"${p}_mv")(s"default.${p}_src") shouldBe latest(s"${p}_src")
    }
  }
}
