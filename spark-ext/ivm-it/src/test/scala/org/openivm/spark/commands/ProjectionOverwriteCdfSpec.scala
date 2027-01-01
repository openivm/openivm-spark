package org.openivm.spark.commands

import org.apache.spark.sql.functions.col
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ProjectionOverwriteCdfSpec extends IvmParitySpecBase("projection-overwrite") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", "spark.databricks.delta.retentionDurationCheck.enabled" -> "false")

  it("overwrites a strict projection for a replaced input and keeps its dependent current") {
    val input     = "prowo_input"
    val parent    = "prowo_parent"
    val child     = "prowo_child"
    val policy    = "REFRESH POLICY INCREMENTAL STRICT"
    val exact     = "WITH ('changeFeedMode'='cdf', 'skipChangeCommits'='false')"
    val body      = s"SELECT id, payload FROM $input"
    val childBody = s"SELECT COUNT(*) AS n, SUM(payload) AS total FROM $parent"
    sql(s"CREATE TABLE $input (id BIGINT, payload BIGINT) USING DELTA")
    sql(s"INSERT INTO $input SELECT id, id FROM range(50)")
    sql(s"INSERT INTO $input SELECT id + 50, id + 50 FROM range(50)")
    val location = sql(s"DESCRIBE DETAIL $input").head().getAs[String]("location")
    sql(s"CREATE MATERIALIZED VIEW $parent $policy AS SELECT id, payload FROM delta.`$location` $exact")
    sql(s"CREATE MATERIALIZED VIEW $child $policy AS $childBody")

    def profile = sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .filter(_.getAs[String]("view_name").endsWith(parent))

    def check(step: String, inserted: Long, deleted: Long): Unit = {
      val start    = mvDataVersion(parent)
      val previous = profile.map(_.getAs[String]("refresh_id")).toSet
      refreshMv(parent)
      mvDataVersion(parent) shouldBe start + 1L
      assertMvCorrect(parent, body)
      val fresh = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", start + 1L)
        .load(mvDataLocation(parent))
      fresh.where(col("_change_type") === "insert").count() shouldBe inserted
      fresh.where(col("_change_type") === "delete").count() shouldBe deleted
      val names = profile.filterNot(row => previous(row.getAs[String]("refresh_id"))).map(_.getAs[String]("step_name"))
      names should contain(step)
      if (step == "delta_input_projection_overwrite") names should not contain "calendar_projection_net"
      refreshMv(child)
      assertMvCorrect(child, childBody)
    }

    val replace = "delta_input_projection_overwrite"
    sql(s"INSERT OVERWRITE $input SELECT id, id + 5 FROM range(100)")
    sql(s"VACUUM $input RETAIN 0 HOURS")
    check(replace, 100L, 100L)
    sql(s"INSERT OVERWRITE $input SELECT id, id + 5 + CASE WHEN id = 0 THEN 1 ELSE 0 END FROM range(100)")
    check(replace, 100L, 100L)
    sql(s"INSERT INTO $input VALUES (101, 101)")
    check("calendar_projection_append", 1L, 0L)
    sql(s"DELETE FROM $input WHERE id = 101")
    check("calendar_projection_net", 0L, 1L)
    sql(s"INSERT OVERWRITE $input SELECT id, id FROM range(0)")
    check(replace, 0L, 100L)
  }

  it("uses the pinned snapshot when a replacement retires nearly all input bytes") {
    val input = "prowo_large"
    val view  = "prowo_large_view"
    val query = s"SELECT id, payload FROM $input"
    sql(s"CREATE TABLE $input (id BIGINT, payload STRING, p INT) USING DELTA PARTITIONED BY (p)")
    sql(s"INSERT INTO $input SELECT id, sha2(CAST(id AS STRING), 256), 1 FROM range(1000)")
    sql(s"INSERT INTO $input VALUES (-1, 'kept', 0)")
    sql(
      s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query " +
        "WITH ('changeFeedMode'='log', 'skipChangeCommits'='false')"
    )
    sql(s"DELETE FROM $input WHERE p = 1")
    refreshMv(view)
    sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .filter(_.getAs[String]("view_name").endsWith(view))
      .map(_.getAs[String]("step_name")) should contain("delta_input_projection_overwrite")
    assertMvCorrect(view, query)
  }

}
