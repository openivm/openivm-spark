package org.openivm.spark.commands

import org.openivm.spark.common.RefreshSqlLogCatalog
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A fact joined twice to the same dimension, as TPC-DI's `fact_holdings` joins
  * `dim_trade` for the current and for the previous trade. The term for the
  * changed dimension joins the stored fact to the stored dimension and then
  * to the changed rows; the changed keys must bound that inner join, and the
  * result must still equal a full recompute.
  */
class NestedJoinKeyBoundCdfSpec extends IvmParitySpecBase("nested-join-key-bound") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map("spark.openivm.queryLog.enabled" -> "true")
  override protected def keepCompiledProgram: Boolean        = true

  // The fact and the dimension are views themselves, so the refresh reads their earlier versions.
  private def query(holdings: String, trades: String): String =
    s"""SELECT ct.label AS current_label, pt.label AS previous_label, h.quantity
       |FROM $holdings h
       |JOIN $trades ct ON h.trade_id = ct.trade_id
       |JOIN $trades pt ON h.previous_trade_id = pt.trade_id""".stripMargin

  private def refreshStatements(): Seq[String] = {
    refreshMv("holding_rows")
    refreshMv("trade_rows")
    RefreshSqlLogCatalog.removeAll(spark)
    refreshMv("holding_labels")
    assertMvCorrect("holding_labels", query("holdings", "trades"))
    sql("SHOW OPENIVM QUERY LOG").collect().map(_.getString(9)).toSeq
  }

  it("bounds the stored join by the changed dimension keys and matches a full recompute") {
    sql("CREATE TABLE trades(trade_id BIGINT, label STRING) USING DELTA")
    sql("CREATE TABLE holdings(trade_id STRING, previous_trade_id STRING, quantity INT) USING DELTA")
    sql("INSERT INTO trades SELECT id, concat('t', id) FROM range(1, 41)")
    // Every holding points at an earlier trade; trade 7 is the previous trade of several.
    sql(
      "INSERT INTO holdings SELECT CAST(id AS STRING), CAST(CASE WHEN id % 4 = 0 THEN 7 ELSE id - 1 END AS STRING), " +
        "CAST(id * 10 AS INT) FROM range(2, 41)"
    )
    sql("INSERT INTO holdings VALUES ('12', '7', 120), (NULL, '7', 1), ('9', NULL, 2), ('99', '7', 3)")
    sql("CREATE MATERIALIZED VIEW holding_rows AS SELECT trade_id, previous_trade_id, quantity FROM holdings")
    sql("CREATE MATERIALIZED VIEW trade_rows AS SELECT trade_id, label FROM trades")
    sql(s"CREATE MATERIALIZED VIEW holding_labels AS ${query("holding_rows", "trade_rows")}")
    assertMvCorrect("holding_labels", query("holdings", "trades"))

    // Both sides change, as in every TPC-DI batch: a relabelled previous
    // trade, a removed one, and a holding whose trades arrive in the same refresh.
    sql("UPDATE trades SET label = 'seven' WHERE trade_id = 7")
    sql("DELETE FROM trades WHERE trade_id = 20")
    sql("INSERT INTO trades VALUES (50, 't50'), (51, 't51')")
    sql("INSERT INTO holdings VALUES ('51', '50', 510), ('50', '7', 500), ('51', '50', 510)")
    val bothSides = refreshStatements()
    withClue(bothSides.map(_.take(12000)).mkString("\n---\n")) {
      bothSides.exists(statement =>
        "(?is)INNER\\s+JOIN\\s+t\\d+_(?:join|union)\\s+ON\\s[^\\n]*?previous_trade_id[^\\n]*\\s+WHERE\\s[^\\n]*?previous_trade_id[^\\n]*?\\sIN\\s*\\(".r
          .findFirstIn(statement)
          .isDefined
      ) shouldBe true
    }

    // Only the dimension changes.
    sql("INSERT INTO trades VALUES (20, 'twenty again')")
    sql("UPDATE trades SET label = 'one' WHERE trade_id = 1")
    refreshStatements()

    sql("DELETE FROM holdings WHERE previous_trade_id = '7' AND quantity > 200")
    sql("UPDATE trades SET label = 'seven again' WHERE trade_id = 7")
    sql("UPDATE holdings SET previous_trade_id = '50' WHERE trade_id = '3'")
    refreshStatements()

    // A dimension row that appears twice doubles the rows it joins to.
    sql("INSERT INTO trades VALUES (7, 'seven twin')")
    refreshStatements()
  }
}
