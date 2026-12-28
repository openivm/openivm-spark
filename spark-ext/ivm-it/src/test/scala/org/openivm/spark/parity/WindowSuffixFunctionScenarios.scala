package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** Appending a partition's new rows without recomputing it keeps every existing row only for functions whose value
  * depends on the row and the rows before it, and only when the view's rows are the windows' input. LEAD, PERCENT_RANK
  * and CUME_DIST change existing rows on append, and a view that filters its windows' output cannot rebuild a
  * partition from its own rows.
  */
abstract class WindowSuffixFunctionScenarios extends IvmParitySpecBase("window-suffix-function") {
  self: IvmParityMode =>

  private val seed = "(1,1,10),(2,1,20),(3,2,30)"

  private def assertView(prefix: String, columns: String, body: String => String, rows: String*): Unit = {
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

  private def windowed(window: String)(src: String): String = s"SELECT id, g, v, $window AS w FROM $src"

  it("recomputes the percent rank of existing rows when an appended row grows the partition") {
    assertView(
      "wsf_prank",
      "id INT, g INT, v INT",
      windowed("PERCENT_RANK() OVER (PARTITION BY g ORDER BY v)"),
      seed,
      "(4,1,30)"
    )
  }

  it("recomputes the cumulative distribution of existing rows when an appended row grows the partition") {
    assertView(
      "wsf_cume",
      "id INT, g INT, v INT",
      windowed("CUME_DIST() OVER (PARTITION BY g ORDER BY v)"),
      seed,
      "(4,1,30)"
    )
  }

  it("recomputes CUME_DIST and PERCENT_RANK under default and STRICT policies when appended ids sort last") {
    sql("CREATE TABLE wsf_dist_src (id INT, g INT, v INT) USING DELTA")
    sql("INSERT INTO wsf_dist_src VALUES (1,1,10),(2,1,20),(3,2,30),(4,2,30)")
    val views = for {
      (name, function) <- Seq("wsf_dist_cume" -> "CUME_DIST", "wsf_dist_prank" -> "PERCENT_RANK")
      (suffix, policy) <- Seq("" -> "", "_strict" -> "REFRESH POLICY INCREMENTAL STRICT")
    } yield (s"$name$suffix", policy, windowed(s"$function() OVER (PARTITION BY g ORDER BY id)")("wsf_dist_src"))
    views.foreach { case (mv, policy, body) => sql(s"CREATE MATERIALIZED VIEW $mv $policy AS $body") }
    sql("INSERT INTO wsf_dist_src VALUES (5,1,30),(6,2,40)")
    views.foreach { case (mv, _, body) =>
      refreshMv(mv)
      assertMvCorrect(mv, body)
    }
  }

  it("updates the previous last row's LEAD when a row is appended under an ascending key") {
    assertView(
      "wsf_lead",
      "id INT, g INT, v INT",
      windowed("LEAD(v) OVER (PARTITION BY g ORDER BY id)"),
      seed,
      "(4,1,30)"
    )
  }

  it("updates the previous inventory event's next event time when a later event arrives") {
    assertView(
      "wsf_inventory",
      "inventory_arm_id STRING, event_time STRING, is_delete_event BOOLEAN, version_id INT, event_id INT",
      src =>
        "SELECT inventory_arm_id, event_time, version_id, event_id, LEAD(event_time) OVER (" +
          "PARTITION BY inventory_arm_id ORDER BY CAST(event_time AS TIMESTAMP), COALESCE(is_delete_event, FALSE), " +
          "COALESCE(CAST(version_id AS STRING), ''), COALESCE(CAST(event_id AS STRING), '')) AS next_event_time " +
          s"FROM $src",
      "('a1','2026-01-01 00:00:00',FALSE,1,1),('a1','2026-01-02 00:00:00',FALSE,2,2)",
      "('a1','2026-01-03 00:00:00',TRUE,3,3)"
    )
  }

  it("ranks an appended row among every input row when the view keeps only later ranks") {
    assertView(
      "wsf_later",
      "id INT, g INT, v INT",
      src =>
        "SELECT id, g, v, rn FROM (SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn " +
          s"FROM $src) ranked WHERE rn > 1",
      seed,
      "(4,1,30)"
    )
  }

  it("reads an appended row's previous value from every input row when the view filters the windowed rows") {
    assertView(
      "wsf_lag",
      "id INT, g INT, v INT",
      src =>
        "SELECT id, g, v, pv FROM (SELECT id, g, v, LAG(v) OVER (PARTITION BY g ORDER BY id) AS pv " +
          s"FROM $src) lagged WHERE v > 10",
      "(1,1,20),(2,1,5),(3,2,30)",
      "(4,1,40)"
    )
  }
}

class WindowSuffixFunctionSpec    extends WindowSuffixFunctionScenarios with InterceptMode
class WindowSuffixFunctionCdfSpec extends WindowSuffixFunctionScenarios with CdfMode
