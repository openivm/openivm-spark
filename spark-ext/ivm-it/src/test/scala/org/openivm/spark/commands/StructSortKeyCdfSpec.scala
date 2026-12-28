package org.openivm.spark.commands

import org.apache.spark.sql.Row
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A `struct(...)` window sort key, such as the `struct(*)` tiebreak INCREMENTAL STRICT asks for, orders rows as its
  * fields do, whether it stays in the window or Spark computes it below the window as a column of its own (`_w1`). On
  * both lines the refresh reads it as its fields, as it reads them listed (#362).
  */
class StructSortKeyCdfSpec extends IvmParitySpecBase("struct-sort-key") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, policy: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  it("follows only the old and new winners of a partition whose ties a struct(*) breaks") {
    sql("CREATE TABLE ssk_hosts(id INT, room STRING, rev INT) USING DELTA")
    sql("CREATE TABLE ssk_log(meter STRING, room STRING, rev INT, active INT) USING DELTA")
    sql("CREATE TABLE ssk_reported(meter STRING) USING DELTA")
    sql("INSERT INTO ssk_hosts VALUES (1, 'one', 1), (2, 'two', 1), (3, 'none', 1), (4, 'three', 1)")
    sql("INSERT INTO ssk_hosts SELECT CAST(id AS INT), 'crowd', 1 FROM range(100, 140)")
    sql(
      """INSERT INTO ssk_log VALUES ('A', 'crowd', 1, 1), ('a', 'ONE', 2, 1), ('A', 'crowd', 99, 0),
        |('b', 'crowd', 1, 1), ('B', NULL, 2, 1), ('c', 'three', 1, 1)""".stripMargin
    )
    sql("INSERT INTO ssk_reported VALUES ('c')")
    val query =
      """WITH latest AS (
        | SELECT *, ROW_NUMBER() OVER (PARTITION BY LOWER(meter) ORDER BY rev DESC, struct(*)) AS pos
        | FROM ssk_log WHERE active = 1
        |), shown AS (
        | SELECT LOWER(COALESCE(l.room, 'NONE')) AS room
        | FROM latest l LEFT ANTI JOIN ssk_reported x ON LOWER(l.meter) = x.meter WHERE l.pos = 1
        |), totals AS (
        | SELECT room, COUNT(*) AS n FROM shown GROUP BY room
        |), hosts AS (
        | SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY rev DESC, struct(*)) AS pos FROM ssk_hosts
        |)
        |SELECT h.id, h.room, t.n FROM hosts h LEFT JOIN totals t ON h.room = t.room WHERE h.pos = 1""".stripMargin
    create("ssk_counts", "INCREMENTAL STRICT", query)
    Seq(
      // The old winner survives below a new one, and the inactive row must not hide it.
      "INSERT INTO ssk_log VALUES ('A', 'two', 3, 1)",
      // Removing the winner exposes the previous one again.
      "DELETE FROM ssk_log WHERE rev = 3",
      // Only membership moves.
      "UPDATE ssk_reported SET meter = 'b' WHERE meter = 'c'"
    ).foreach { change =>
      sql(change)
      withClue(s"after $change: ") {
        refresh("ssk_counts").getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect("ssk_counts", query)
      }
    }
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(s => s.viewName.endsWith("ssk_counts") && s.stepName == "window_surviving_winners") shouldBe true
  }
}
