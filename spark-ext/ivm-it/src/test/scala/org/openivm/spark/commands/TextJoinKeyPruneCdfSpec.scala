package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshSqlLogAsyncFlusher, RefreshSqlLogCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Join-term key pruning compares each stored side with the changed keys as literals. Delta skips stored files by
  * statistics that record bytes that aren't valid UTF-8 as U+FFFD, so a valid non-ASCII key must still find its
  * stored match there (#562 row 2).
  */
class TextJoinKeyPruneCdfSpec extends IvmParitySpecBase("text-join-key-prune") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.QueryLogEnabledKey                       -> "true",
    "spark.databricks.delta.stats.collect"               -> "true",
    "spark.databricks.delta.dataSkipping.numIndexedCols" -> "32",
    "spark.sql.files.openCostInBytes"                    -> "1"
  )

  private def text(hex: String): String = s"CAST(X'$hex' AS STRING)"

  /** Refreshes `view` and tells whether it pruned a stored side by literal keys. */
  private def keyPruned(view: String): Boolean = {
    RefreshSqlLogAsyncFlusher.awaitQuiescence(30000L)
    RefreshSqlLogCatalog.removeAll(spark)
    refreshMv(view)
    RefreshSqlLogAsyncFlusher.awaitQuiescence(30000L)
    sql("SHOW OPENIVM QUERY LOG").collect().map(_.getString(9)).exists(_.contains("IN (CAST(X'"))
  }

  private def joined(prefix: String, stored: String): (String, String) = {
    sql(s"CREATE TABLE ${prefix}_a (k STRING, x INT) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_b (k STRING, y INT) USING DELTA")
    sql(s"INSERT INTO ${prefix}_a VALUES ('k1', 1)")
    sql(s"INSERT INTO ${prefix}_b VALUES $stored")
    val query = s"SELECT a.k, a.x, b.y FROM ${prefix}_a a INNER JOIN ${prefix}_b b ON a.k = b.k"
    sql(s"CREATE MATERIALIZED VIEW ${prefix}_v REFRESH POLICY INCREMENTAL STRICT AS $query")
    s"${prefix}_v" -> query
  }

  it("joins a non-ASCII key to its stored row in a file whose lowest key isn't valid UTF-8") {
    val (view, query) = joined("tjk_low", s"(${text("80")}, 1), (${text("C3A9")}, 2)")
    sql(s"INSERT INTO tjk_low_a VALUES (${text("C3A9")}, 7)")
    keyPruned(view) shouldBe true
    assertMvCorrect(view, query)
  }

  it("joins an ASCII key stored in a file whose highest key isn't valid UTF-8") {
    val (view, query) = joined("tjk_ascii", s"(${text("FF")}, 1), ('k2', 3)")
    sql("INSERT INTO tjk_ascii_a VALUES ('k2', 7)")
    keyPruned(view) shouldBe true
    assertMvCorrect(view, query)
  }

  it("joins a key that isn't valid UTF-8 to its stored row without pruning by it") {
    val (view, query) = joined("tjk_bad", s"(${text("80")}, 1), (${text("C3A9")}, 2), ('k1', 3)")
    sql(s"INSERT INTO tjk_bad_a VALUES (${text("80")}, 8)")
    keyPruned(view) shouldBe false
    assertMvCorrect(view, query)
  }
}
