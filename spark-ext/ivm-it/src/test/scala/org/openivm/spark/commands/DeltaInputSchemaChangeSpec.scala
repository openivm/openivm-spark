package org.openivm.spark.commands

import org.openivm.spark.common.{DeltaSourceChanges, FeatureGate}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A relation-local Delta input that had writes since the last refresh and then gained, renamed or dropped a column
  * its views do not read (#320). Under column mapping Delta reads each change-feed range with the schema that range
  * ends at, so a range written before the change lacks the new name. The views must keep refreshing incrementally and
  * exactly; a column they read that changed identity refuses typed, naming the view, the input and the remedy.
  */
class DeltaInputSchemaChangeSpec extends IvmParitySpecBase("delta-input-schema-change") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "6e1f3a5c7b9d42e0a1c3e5f7b9d1f3a5"
  private val mapped =
    "'delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5'"

  /** `oracle` is `body` without relation-local options. */
  private case class View(name: String, body: String, oracle: String, strict: Boolean = false)

  private def inputs(prefix: String, columnMapping: Boolean = true): (String, String) = {
    val props            = if (columnMapping) s" TBLPROPERTIES ($mapped)" else ""
    val (events, lookup) = (s"${prefix}_src", s"${prefix}_lkp")
    sql(s"CREATE TABLE $events (id INT, g STRING, v INT, ts TIMESTAMP, owner STRING, note STRING) USING DELTA$props")
    sql(
      s"INSERT INTO $events VALUES (1, 'a', 10, TIMESTAMP '2026-01-01 00:00:00', 'x', 'n1'), " +
        "(2, 'b', 20, TIMESTAMP '2026-01-02 00:00:00', 'y', 'n2'), (3, 'a', 30, TIMESTAMP '2026-01-03 00:00:00', 'x', 'n3')"
    )
    sql(s"CREATE TABLE $lookup (id STRING, tag STRING, note STRING) USING DELTA$props")
    sql(s"INSERT INTO $lookup VALUES ('x', 'X', 'l1'), ('y', 'Y', 'l2')")
    (events, lookup)
  }

  private def lookup(table: String, relationLocal: Boolean): String = {
    val options = if (relationLocal) " WITH ('changeFeedMode' = 'cdf', 'skipChangeCommits' = 'false')" else ""
    s"(SELECT id, max(tag) AS tag FROM $table$options GROUP BY id)"
  }

  /** A lookup view with explicit columns and a clocked one, each under AUTO and STRICT, and an ordinary aggregate. */
  private def views(prefix: String, events: String, table: String, clocked: Boolean = true): Seq[View] = {
    def plain(o: String) = s"SELECT d.id, d.v, o.tag FROM $events d LEFT JOIN $o o ON d.owner = o.id"
    def windowed(o: String) =
      "WITH cutoff AS (SELECT current_timestamp() AS ts), " +
        s"events AS (SELECT e.* FROM $events e CROSS JOIN cutoff WHERE e.ts <= cutoff.ts), " +
        "states AS (SELECT g, id, owner, lead(v) OVER (PARTITION BY g ORDER BY id, v, owner) AS following " +
        "FROM events) " +
        s"SELECT coalesce(s.g, '-') AS k, s.id, s.following, o.tag FROM states s LEFT JOIN $o o ON s.owner = o.id"
    val (local, plainLookup) = (lookup(table, relationLocal = true), lookup(table, relationLocal = false))
    val aggregate            = s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM $events GROUP BY g"
    Seq(
      View(s"${prefix}_lk", plain(local), plain(plainLookup)),
      View(s"${prefix}_lk_strict", plain(local), plain(plainLookup), strict = true),
      View(s"${prefix}_agg", aggregate, aggregate)
    ) ++ (if (!clocked) Nil
          else
            Seq(
              View(s"${prefix}_clk", windowed(local), windowed(plainLookup)),
              View(s"${prefix}_clk_strict", windowed(local), windowed(plainLookup), strict = true)
            ))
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
    withClue(s"${view.name}: ")(outcome shouldBe "incremental_executed")
    assertMvCorrect(view.name, view.oracle)
  }

  private def event(events: String, id: Int, rest: String): Unit =
    sql(s"INSERT INTO $events VALUES ($id, 'c', ${id * 10}, TIMESTAMP '2026-01-0${id % 9 + 1} 00:00:00', 'x'$rest)")

  /** Views over fresh inputs, refreshed once; then writes to the input that changes, the change, and more writes. */
  private def scenario(prefix: String, lookupChanges: Boolean, change: String => Unit, after: String): Unit = {
    val (events, table) = inputs(prefix)
    val all             = views(prefix, events, table)
    all.foreach(create)
    event(events, 4, ", 'n4'")
    refreshed(all)
    if (lookupChanges) {
      sql(s"UPDATE $table SET tag = 'Y2' WHERE id = 'y'")
      sql(s"INSERT INTO $table VALUES ('z', 'Z', 'l3')")
      change(table)
    } else {
      event(events, 5, ", 'n5'")
      sql(s"UPDATE $events SET v = v + 1 WHERE id = 2")
      sql(s"DELETE FROM $events WHERE id = 3")
      change(events)
    }
    event(events, 6, after)
    refreshed(all)
    event(events, 7, after)
    sql(s"UPDATE $table SET tag = 'X2' WHERE id = 'x'")
    refreshed(all)
  }

  it("reads changes written before a column is added to the driving input") {
    scenario("disc_src_add", lookupChanges = false, t => sql(s"ALTER TABLE $t ADD COLUMNS (c6x INT)"), ", 'n6', 7")
  }

  it("reads changes written before an unread column of the driving input is renamed") {
    scenario("disc_src_ren", lookupChanges = false, t => sql(s"ALTER TABLE $t RENAME COLUMN note TO note2"), ", 'n6'")
  }

  it("reads changes written before an unread column of the driving input is dropped") {
    scenario("disc_src_drop", lookupChanges = false, t => sql(s"ALTER TABLE $t DROP COLUMN note"), "")
  }

  it("reads changes written before a column is added to the lookup") {
    scenario("disc_lkp_add", lookupChanges = true, t => sql(s"ALTER TABLE $t ADD COLUMNS (c6x INT)"), ", 'n6'")
  }

  it("reads changes written before an unread column of the lookup is renamed") {
    scenario("disc_lkp_ren", lookupChanges = true, t => sql(s"ALTER TABLE $t RENAME COLUMN note TO note2"), ", 'n6'")
  }

  it("reads changes written before an unread column of the lookup is dropped") {
    scenario("disc_lkp_drop", lookupChanges = true, t => sql(s"ALTER TABLE $t DROP COLUMN note"), ", 'n6'")
  }

  it("reads a column added without column mapping, by DDL or a schema-merging append, or right after a refresh") {
    def added(prefix: String, columnMapping: Boolean, before: String => Unit, add: String => Unit): Unit = {
      val (events, table) = inputs(prefix, columnMapping)
      val all             = views(prefix, events, table, clocked = false)
      all.foreach(create)
      event(events, 4, ", 'n4'")
      refreshed(all)
      before(events)
      add(events)
      event(events, 8, ", 'n8', 8")
      refreshed(all)
    }
    def mixed(events: String): Unit = {
      event(events, 5, ", 'n5'")
      sql(s"UPDATE $events SET v = v + 1 WHERE id = 2")
      sql(s"DELETE FROM $events WHERE id = 3")
    }
    val ddl = (events: String) => { sql(s"ALTER TABLE $events ADD COLUMNS (c6x INT)"); () }
    added("disc_u1", columnMapping = false, mixed, ddl)
    added("disc_u3", columnMapping = false, event(_, 5, ", 'n5'"), ddl)
    added(
      "disc_u4",
      columnMapping = false,
      event(_, 5, ", 'n5'"),
      events =>
        spark
          .sql(
            "SELECT 7 AS id, 'c' AS g, 70 AS v, TIMESTAMP '2026-01-08 00:00:00' AS ts, 'x' AS owner, 'n7' AS note, 7 AS c6x"
          )
          .write
          .format("delta")
          .mode("append")
          .option("mergeSchema", "true")
          .saveAsTable(events)
    )
    added("disc_u5", columnMapping = true, _ => (), ddl)
  }

  it("refuses a lookup whose read column changed identity between writes, naming the view, input and remedy") {
    val (events, table) = inputs("disc_readd")
    val view            = views("disc_readd", events, table, clocked = false).head
    create(view)
    event(events, 4, ", 'n4'")
    refreshed(Seq(view))
    sql(s"UPDATE $table SET tag = 'Y2' WHERE id = 'y'")
    sql(s"ALTER TABLE $table DROP COLUMN tag")
    sql(s"ALTER TABLE $table ADD COLUMNS (tag STRING)")
    sql(s"INSERT INTO $table VALUES ('z', 'l3', 'Z')")
    val before = mvDataVersion(view.name)
    val error = intercept[DeltaSourceChanges.ReadContractChange](
      sql(s"REFRESH MATERIALIZED VIEW ${view.name}").collect()
    )
    val message = error.getMessage
    message should include(view.name)
    message should include(table)
    message should include("dropped `tag`")
    message should include("RESUME INPUTS FROM CURRENT SNAPSHOT")
    message should include(s"DROP MATERIALIZED VIEW ${view.name} and CREATE it again")
    val refusedResume = intercept[DeltaSourceChanges.ReadContractChange](
      sql(s"ALTER MATERIALIZED VIEW ${view.name} RESUME INPUTS FROM CURRENT SNAPSHOT").collect()
    )
    refusedResume.version shouldBe error.version
    mvDataVersion(view.name) shouldBe before
    sql(s"DROP MATERIALIZED VIEW ${view.name}").collect()
    create(view)
    assertMvCorrect(view.name, view.oracle)
    event(events, 5, ", 'n5'")
    refreshed(Seq(view))
  }
}
