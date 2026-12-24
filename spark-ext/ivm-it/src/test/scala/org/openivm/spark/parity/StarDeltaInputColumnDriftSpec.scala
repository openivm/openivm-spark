package org.openivm.spark.parity

import org.openivm.spark.commands.{MaterializedViewLifecycle, SourceReadColumns}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A view that reads its driving input through `SELECT *` in a CTE or a subquery and joins a relation-local lookup
  * reads only the input columns it keeps (#319). Adding, renaming or dropping another column of that input keeps its
  * subscription incremental. A column that reaches its output refuses with a remedy a Delta subscription accepts.
  */
class StarDeltaInputColumnDriftSpec extends IvmParitySpecBase("star-delta-input-column-drift") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "2b7d4f6a8c0e41d3a5b7c9d1e3f5a7b9"
  private val mapped =
    "'delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5'"

  /** `oracle` is `body` without relation-local options. */
  private case class View(
      name: String,
      body: String,
      oracle: String,
      strict: Boolean = false,
      outcome: String = "incremental_executed"
  )

  private def inputs(prefix: String): (String, String) = {
    val (events, lookup) = (s"${prefix}_src", s"${prefix}_lkp")
    sql(
      s"CREATE TABLE $events (id INT, g STRING, v INT, owner STRING, ts TIMESTAMP, note STRING) USING DELTA " +
        s"TBLPROPERTIES ($mapped)"
    )
    sql(
      s"INSERT INTO $events VALUES (1, 'a', 10, 'x', TIMESTAMP '2026-01-01 00:00:00', 'n1'), " +
        "(2, 'b', 20, 'y', TIMESTAMP '2026-01-02 00:00:00', 'n2'), (3, 'a', 30, 'x', TIMESTAMP '2026-01-03 00:00:00', 'n3')"
    )
    sql(s"CREATE TABLE $lookup (id STRING, tag STRING) USING DELTA")
    sql(s"INSERT INTO $lookup VALUES ('x', 'X'), ('y', 'Y')")
    (events, lookup)
  }

  private def lookup(table: String, relationLocal: Boolean, aggregate: String = "first"): String = {
    val options = if (relationLocal) " WITH ('changeFeedMode' = 'cdf', 'skipChangeCommits' = 'false')" else ""
    s"(SELECT id, $aggregate(tag) AS tag FROM $table$options GROUP BY id)"
  }

  private def importing(events: String, o: String): String =
    s"WITH events AS (SELECT e.* FROM $events e) SELECT d.id, d.v, o.tag FROM events d LEFT JOIN $o o ON d.owner = o.id"

  /** Import-CTE, subquery and clocked lookup views that keep `id`, `g`, `v`, `owner` and `ts` of `events`. */
  private def views(prefix: String, events: String, table: String): Seq[View] = {
    def subquery(o: String) =
      s"SELECT d.id, d.v, o.tag FROM (SELECT * FROM $events) d LEFT JOIN $o o ON d.owner = o.id"
    def clocked(o: String) =
      "WITH cutoff AS (SELECT current_timestamp() AS ts), " +
        s"events AS (SELECT e.* FROM $events e CROSS JOIN cutoff WHERE e.ts <= cutoff.ts), " +
        "states AS (SELECT *, lead(v) OVER (PARTITION BY g ORDER BY id) AS following FROM events) " +
        s"SELECT coalesce(s.g, '-') AS k, s.id, s.following, o.tag FROM states s LEFT JOIN $o o ON s.owner = o.id"
    val (local, plain) = (lookup(table, relationLocal = true), lookup(table, relationLocal = false))
    Seq(
      View(s"${prefix}_imp", importing(events, local), importing(events, plain)),
      View(
        s"${prefix}_imp_strict",
        importing(events, lookup(table, relationLocal = true, aggregate = "max")),
        importing(events, lookup(table, relationLocal = false, aggregate = "max")),
        strict = true
      ),
      View(s"${prefix}_sub", subquery(local), subquery(plain)),
      View(s"${prefix}_clocked", clocked(local), clocked(plain)),
      View(s"${prefix}_full", importing(events, plain), importing(events, plain), outcome = "full_refresh_executed")
    )
  }

  private def create(view: View): Unit = {
    val policy = if (view.strict) "REFRESH POLICY INCREMENTAL STRICT " else ""
    sql(
      s"CREATE MATERIALIZED VIEW ${view.name} " +
        s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash') ${policy}AS ${view.body}"
    ).collect()
  }

  private def refreshed(views: Seq[View]): Unit = views.foreach { view =>
    val outcome =
      sql(s"REFRESH MATERIALIZED VIEW ${view.name} EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
    withClue(s"${view.name}: ")(outcome shouldBe view.outcome)
    assertMvCorrect(view.name, view.oracle)
  }

  private def failure(view: View): String = {
    val error = intercept[Exception](sql(s"REFRESH MATERIALIZED VIEW ${view.name}").collect())
    Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n")
  }

  /** A refusal a Delta subscription can recover from: CREATE OR REPLACE cannot redefine it, DROP and CREATE can. */
  private def recreated(views: Seq[View]): Unit = views.foreach { view =>
    withClue(s"${view.name}: ") {
      val message = failure(view)
      message should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
      message should include("DROP and recreate")
    }
    sql(s"DROP MATERIALIZED VIEW ${view.name}")
    create(view)
  }

  // Each write follows the change, after the views last refreshed.
  private def write(events: String, table: String, id: Int, rest: String): Unit = {
    sql(s"INSERT INTO $events VALUES ($id, 'a', ${id * 10}, 'x', TIMESTAMP '2026-01-05 00:00:00'$rest)")
    sql(s"UPDATE $table SET tag = 'X$id' WHERE id = 'x'")
  }

  private def prepared(prefix: String): (String, String, Seq[View]) = {
    val (events, table) = inputs(prefix)
    val all             = views(prefix, events, table)
    all.foreach(create)
    write(events, table, 4, ", 'n4'")
    refreshed(all)
    (events, table, all)
  }

  it("maintains import-CTE lookup views after their driving input gains a column") {
    val (events, table, all) = prepared("starlocal_add")
    sql(s"ALTER TABLE $events ADD COLUMNS (c6x INT)")
    write(events, table, 5, ", 'n5', 7")
    refreshed(all)
    write(events, table, 6, ", 'n6', 8")
    refreshed(all)
  }

  it("maintains import-CTE lookup views after a driving-input column they do not keep is renamed") {
    val (events, table, all) = prepared("starlocal_rename")
    sql(s"ALTER TABLE $events RENAME COLUMN note TO note2")
    write(events, table, 5, ", 'n5'")
    refreshed(all)
  }

  it("maintains import-CTE lookup views after a driving-input column they do not keep is dropped") {
    val (events, table, all) = prepared("starlocal_drop")
    sql(s"ALTER TABLE $events DROP COLUMN note")
    write(events, table, 5, "")
    refreshed(all)
  }

  it("refuses a lookup view whose output reaches a column its driving input gained until it is recreated") {
    val (events, table) = inputs("starlocal_out")
    def body(o: String) =
      s"WITH events AS (SELECT e.* FROM $events e) SELECT d.*, o.tag FROM events d LEFT JOIN $o o ON d.owner = o.id"
    val view =
      View("starlocal_out_all", body(lookup(table, relationLocal = true)), body(lookup(table, relationLocal = false)))
    create(view)
    write(events, table, 4, ", 'n4'")
    refreshed(Seq(view))
    sql(s"ALTER TABLE $events ADD COLUMNS (c6x INT)")
    write(events, table, 5, ", 'n5', 7")
    failure(view) should include("c6x")
    recreated(Seq(view))
    write(events, table, 6, ", 'n6', 8")
    refreshed(Seq(view))
  }

  it("keeps the subscription identity an older engine recorded over every column its view brought in") {
    val (events, table) = inputs("starlocal_old")
    val older           = views("starlocal_old", events, table).take(2)
    SourceReadColumns.withReferencedColumns(spark)(older.foreach(create))
    write(events, table, 4, ", 'n4'")
    refreshed(older)
    sql(s"ALTER TABLE $events ADD COLUMNS (c6x INT)")
    write(events, table, 5, ", 'n5', 7")
    refreshed(older)
    // That identity covers `note`, so renaming it ends the subscription.
    sql(s"ALTER TABLE $events RENAME COLUMN note TO note2")
    write(events, table, 6, ", 'n6', 8")
    recreated(older)
    write(events, table, 7, ", 'n7', 9")
    refreshed(older)
  }
}
