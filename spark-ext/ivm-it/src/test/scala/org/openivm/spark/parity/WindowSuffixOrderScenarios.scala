package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** An insert-only batch may append a window partition's new rows without recomputing it only when they sort after
  * every existing row. The proof reads the first ORDER BY key, so a descending, NULLS LAST or computed first key must
  * keep the recompute instead of proving the order from a later key.
  */
abstract class WindowSuffixOrderScenarios extends IvmParitySpecBase("window-suffix-order") {
  self: IvmParityMode =>

  protected val seed = "(1,1,10),(2,1,20),(3,2,30)"

  protected def assertView(prefix: String, columns: String, body: String => String, rows: String*): Unit = {
    val src = s"${prefix}_src"
    val mv  = s"${prefix}_mv"
    sql(s"CREATE TABLE $src ($columns) USING DELTA")
    sql(s"INSERT INTO $src VALUES ${rows.head}")
    sql(s"CREATE MATERIALIZED VIEW $mv AS ${body(src)}")
    rows.tail.foreach { batch =>
      sql(s"INSERT INTO $src VALUES $batch")
      refreshMv(mv)
      withClue(s"after ($batch): ")(assertMvCorrect(mv, body(src)))
    }
  }

  private def ranked(order: String)(src: String): String =
    s"SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY $order) AS rn FROM $src"

  it("re-ranks a partition when an insert sorts first under a descending first key") {
    assertView("wso_desc", "id INT, g INT, v INT", ranked("v DESC, id"), seed, "(4,2,40)", "(5,1,5),(6,1,50)")
  }

  it("re-ranks a partition when an insert sorts before its NULLS LAST rows") {
    assertView(
      "wso_nulls",
      "id INT, g INT, v INT",
      ranked("v ASC NULLS LAST, id"),
      "(1,1,10),(2,1,NULL),(3,2,30)",
      "(4,1,20)"
    )
  }

  it("re-ranks a partition when an insert sorts first under a computed first key") {
    assertView("wso_expr", "id INT, g INT, v INT", ranked("100 - v, id"), seed, "(4,2,40)")
  }

  it("keeps one latest row per key when an insert outranks the current one") {
    assertView(
      "wso_latest",
      "id INT, g INT, v INT",
      src => s"SELECT id, g, v FROM (${ranked("v DESC, id")(src)}) latest WHERE rn = 1",
      seed,
      "(4,2,40)"
    )
  }

  it("keeps one latest observation per database when a newer one has a higher priority value") {
    assertView(
      "wso_db",
      "instance_name STRING, database_name STRING, observed_at TIMESTAMP, source_priority INT, state STRING",
      src =>
        "SELECT instance_name, database_name, observed_at, source_priority, state FROM (" +
          "SELECT instance_name, database_name, observed_at, source_priority, state, ROW_NUMBER() OVER (" +
          "PARTITION BY instance_name, database_name ORDER BY observed_at DESC, source_priority ASC) AS rn " +
          s"FROM $src) latest WHERE rn = 1",
      "('i1','d1',TIMESTAMP'2026-01-01 00:00:00',1,'old'),('i1','d1',TIMESTAMP'2026-01-02 00:00:00',2,'current')",
      "('i1','d1',TIMESTAMP'2026-01-03 00:00:00',3,'new')"
    )
  }

  it("keeps one current meter row when a newer event arrives under descending NULLS LAST keys") {
    assertView(
      "wso_meter",
      "meter_guid STRING, event_time TIMESTAMP, source_version_timestamp TIMESTAMP, observation_id INT, state STRING",
      src =>
        "SELECT meter_guid, event_time, source_version_timestamp, observation_id, state FROM (" +
          "SELECT meter_guid, event_time, source_version_timestamp, observation_id, state, ROW_NUMBER() OVER (" +
          "PARTITION BY meter_guid ORDER BY event_time DESC, source_version_timestamp DESC NULLS LAST, " +
          s"observation_id DESC) AS rn FROM $src) current_meter WHERE rn = 1",
      "('m1',TIMESTAMP'2026-01-01 00:00:00',NULL,1,'old'),('m1',TIMESTAMP'2026-01-02 00:00:00',NULL,2,'current')",
      "('m1',TIMESTAMP'2026-01-03 00:00:00',TIMESTAMP'2026-01-03 00:00:00',3,'new')"
    )
  }
}

class WindowSuffixOrderSpec extends WindowSuffixOrderScenarios with InterceptMode

// Only a change-feed child reads its parent's insert-only batch through the suffix shortcut.
class WindowSuffixOrderCdfSpec extends WindowSuffixOrderScenarios with CdfMode {
  it("re-ranks a child of a projection view when its parent's insert sorts first") {
    val window = "ROW_NUMBER() OVER (PARTITION BY g ORDER BY v DESC, id) AS rn"
    sql("CREATE TABLE wso_chain_src (id INT, g INT, v INT) USING DELTA")
    sql(s"INSERT INTO wso_chain_src VALUES $seed")
    sql("CREATE MATERIALIZED VIEW wso_chain_p AS SELECT id, g, v FROM wso_chain_src")
    sql(s"CREATE MATERIALIZED VIEW wso_chain_c AS SELECT id, g, v, $window FROM wso_chain_p")
    sql("INSERT INTO wso_chain_src VALUES (4,2,40)")
    refreshMv("wso_chain_p")
    refreshMv("wso_chain_c")
    assertMvCorrect("wso_chain_c", s"SELECT id, g, v, $window FROM wso_chain_src")
  }
}
