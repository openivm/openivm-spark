package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A projection that LEFT JOINs a fact to a dimension. When only fact rows change, the view's change is the old and new
  * image of each changed fact row: the dimension rows they join didn't change. The fact holds 20,000 rows whose join key
  * repeats 20 times (1,000 keys); 1% of the keys have no dimension row. An UPDATE of a column the view selects, on 10
  * fact rows with 10 different keys, changes 10 view rows. The refresh must leave the view equal to its definition
  * (two-way EXCEPT ALL), and the view's change feed for that refresh must carry about those 10 rows, not every row that
  * shares a join key with a change.
  */
class LeftJoinProjectionFanoutSpec extends IvmParitySpecBase("left-join-projection-fanout") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val changed = 10

  override def beforeAll(): Unit = {
    super.beforeAll()
    sql("CREATE TABLE ljpf_fact (row_id BIGINT, sub_id STRING, status STRING) USING DELTA")
    spark.sql("INSERT INTO ljpf_fact SELECT id, CONCAT('s', id % 1000), 'open' FROM range(20000)")
    sql("CREATE TABLE ljpf_dim (sub_id STRING, tier STRING) USING DELTA")
    spark.sql("INSERT INTO ljpf_dim SELECT CONCAT('s', id), CONCAT('t', id % 3) FROM range(990)")
  }

  /** The Delta table that stores the view's rows: its backing table when it keeps hidden columns. */
  private def stored(view: String): String =
    if (spark.catalog.tableExists(s"${view}__ivm_data")) s"${view}__ivm_data" else view

  private def lastVersion(table: String): Long =
    spark.sql(s"DESCRIBE HISTORY $table LIMIT 1").head().getAs[Long]("version")

  /** Deleted and inserted rows in the table's change feed after `version`. */
  private def feed(table: String, version: Long): (Long, Long) = {
    val counts = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .table(table)
      .groupBy("_change_type")
      .count()
      .collect()
      .map(r => r.getString(0) -> r.getLong(1))
      .toMap
    def n(kinds: String*): Long = kinds.map(counts.getOrElse(_, 0L)).sum
    (n("delete", "update_preimage"), n("insert", "update_postimage"))
  }

  it("emits only the changed fact rows when a fact row's selected column changes") {
    val view = "ljpf_v"
    val query =
      "SELECT f.row_id, f.status, COALESCE(d.tier, 'none') AS tier FROM ljpf_fact f LEFT JOIN ljpf_dim d ON f.sub_id = d.sub_id"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    val table  = stored(view)
    val before = lastVersion(table)
    spark.sql(s"UPDATE ljpf_fact SET status = 'closed' WHERE row_id < $changed")
    sql(s"REFRESH MATERIALIZED VIEW $view").collect()
    assertMvCorrect(view, query)
    val (deleted, inserted) = feed(table, before)
    withClue(s"$view's change feed for $changed changed fact rows: $deleted deletes, $inserted inserts: ") {
      deleted should be <= changed * 3L
      inserted should be <= changed * 3L
    }
  }

  it("emits only the changed rows of facts with no dimension row, a NULL key or a duplicate") {
    val view = "ljpf_w"
    val query =
      "SELECT f.row_id, f.status, COALESCE(d.tier, 'none') AS tier FROM ljpf_fact f LEFT JOIN ljpf_dim d ON f.sub_id = d.sub_id"
    spark.sql("INSERT INTO ljpf_fact VALUES (20000, NULL, 'open'), (20001, NULL, 'open'), (20002, 's5', 'open')")
    spark.sql("INSERT INTO ljpf_fact VALUES (20002, 's5', 'open')")
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    val table  = stored(view)
    val before = lastVersion(table)
    // Keys s990 to s999 have no dimension row. Eight fact rows change.
    spark.sql("UPDATE ljpf_fact SET status = 'closed' WHERE row_id IN (995, 1995, 20000)")
    spark.sql("UPDATE ljpf_fact SET sub_id = NULL WHERE row_id = 996")
    spark.sql("UPDATE ljpf_fact SET sub_id = 's7' WHERE row_id = 20001")
    spark.sql("DELETE FROM ljpf_fact WHERE row_id = 997")
    spark.sql("INSERT INTO ljpf_fact VALUES (20002, 's5', 'open'), (20003, NULL, 'open')")
    sql(s"REFRESH MATERIALIZED VIEW $view").collect()
    assertMvCorrect(view, query)
    val (deleted, inserted) = feed(table, before)
    withClue(s"$view's change feed for 8 changed fact rows: $deleted deletes, $inserted inserts: ") {
      deleted should be <= 8 * 3L
      inserted should be <= 8 * 3L
    }
  }

  it("emits only the changed fact rows when both inputs are materialized views") {
    sql("CREATE MATERIALIZED VIEW ljpf_fact_mv REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM ljpf_fact").collect()
    sql("CREATE MATERIALIZED VIEW ljpf_dim_mv REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM ljpf_dim").collect()
    val view = "ljpf_m"
    val query = "SELECT f.row_id, f.status, COALESCE(d.tier, 'none') AS tier FROM ljpf_fact_mv f " +
      "LEFT JOIN ljpf_dim_mv d ON f.sub_id = d.sub_id"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    val table  = stored(view)
    val before = lastVersion(table)
    spark.sql(s"UPDATE ljpf_fact SET status = 'held' WHERE row_id BETWEEN 100 AND ${99 + changed}")
    sql("REFRESH MATERIALIZED VIEW ljpf_fact_mv").collect()
    sql(s"REFRESH MATERIALIZED VIEW $view").collect()
    assertMvCorrect(view, query)
    val (deleted, inserted) = feed(table, before)
    withClue(s"$view's change feed for $changed changed fact rows: $deleted deletes, $inserted inserts: ") {
      deleted should be <= changed * 3L
      inserted should be <= changed * 3L
    }
  }
}
