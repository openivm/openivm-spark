package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A left join published in time order reads and replaces its stored rows only on the days its changed keys hold, as a
  * refresh of changed lookup members and inputs does. The session's zone repeats an hour in autumn, which a bound
  * spelled in that zone could not tell apart.
  */
class LeftJoinKeyBoundsCdfSpec extends IvmParitySpecBase("left-join-key-bounds") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    // A repair here runs to its end however long CREATE's load took on a busy host.
    FeatureGate.RepairLimitMinMsKey -> Long.MaxValue.toString,
    "spark.sql.session.timeZone"    -> "America/Los_Angeles",
    "spark.sql.shuffle.partitions"  -> "4",
    "spark.sql.adaptive.enabled"    -> "false"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private def body(p: String): String =
    s"SELECT f.n, f.ts, f.k, f.bucket, r.label FROM ${p}_events f LEFT JOIN ${p}_dim r ON f.k = r.k"

  /** Forty days of events from 2026-10-01, two of them in the repeated hour of 2026-11-01, clustered by time. */
  private def create(p: String, partitioned: Boolean = true): Unit = {
    sql(s"CREATE TABLE ${p}_events (n BIGINT, ts TIMESTAMP, k INT, bucket INT) USING DELTA")
    sql(s"CREATE TABLE ${p}_dim (k INT, label STRING) USING DELTA")
    sql(
      s"INSERT INTO ${p}_events SELECT id, timestamp_micros(1790812800000000L + id % 40 * 86400000000L + id), " +
        s"CAST(id % 50 AS INT), 1 FROM range(4000)"
    )
    sql(
      s"INSERT INTO ${p}_events VALUES (9000, TIMESTAMP '2026-11-01 08:30:00Z', 1, 1), " +
        s"(9001, TIMESTAMP '2026-11-01 09:30:00Z', 2, 1)"
    )
    sql(s"INSERT INTO ${p}_dim SELECT CAST(id AS INT), CONCAT('d', id) FROM range(25)")
    sql(
      s"CREATE MATERIALIZED VIEW ${p}_mv TBLPROPERTIES ('openivm.publish.table'='${p}_out'," +
        s"'${MaterializedViewLifecycle.QueryHashKey}'='$hash','openivm.publish.clusterBy'='ts') " +
        (if (partitioned) "PARTITIONED BY (bucket) " else "") + s"REFRESH POLICY INCREMENTAL STRICT AS ${body(p)}"
    )
  }

  private def refresh(p: String): String =
    sql(s"REFRESH MATERIALIZED VIEW ${p}_mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  /** Refreshes with a lookup member on four days appearing as well, which the view's changed keys carry, then compares
    * the view and its publication with the query after a refresh that bounded its keys' days.
    */
  private def check(p: String): Unit = {
    sql(s"INSERT INTO ${p}_dim VALUES (49, 'late')")
    refresh(p) shouldBe "incremental_executed"
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.split('.').last == s"${p}_mv")
    withClue(steps.map(r => s"${r.stepName}(${r.detail})").mkString(", ")) {
      steps.count(_.stepName == "left_join_key_bounds") should be > 0
    }
    assertMvCorrect(s"${p}_mv", body(p))
    assertMvCorrect(s"${p}_out", body(p))
  }

  it("bounds keys by a NULL time as well as by their days") {
    create("ljkb_null")
    sql("INSERT INTO ljkb_null_events VALUES (9100, NULL, 3, 1), (9101, NULL, 30, 1)")
    sql("UPDATE ljkb_null_events SET ts = NULL WHERE n = 7")
    check("ljkb_null")
  }

  it("replaces rows that move to another day, one from the second pass of the repeated hour") {
    create("ljkb_move")
    sql("UPDATE ljkb_move_events SET ts = ts + INTERVAL 20 DAYS WHERE n IN (9001, 12)")
    check("ljkb_move")
  }

  it("removes the deleted rows of some days and keeps the rest") {
    create("ljkb_del")
    sql("DELETE FROM ljkb_del_events WHERE n % 40 = 5 OR n = 9001")
    check("ljkb_del")
  }

  it("replaces every copy of a duplicated row, read by position") {
    create("ljkb_dup", partitioned = false)
    sql("INSERT INTO ljkb_dup_events SELECT * FROM ljkb_dup_events WHERE n IN (11, 9001)")
    refresh("ljkb_dup") shouldBe "incremental_executed"
    sql("UPDATE ljkb_dup_events SET k = 7 WHERE n IN (11, 9001)")
    check("ljkb_dup")
  }
}
