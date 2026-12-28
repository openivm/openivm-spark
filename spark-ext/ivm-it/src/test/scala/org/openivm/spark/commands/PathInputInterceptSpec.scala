package org.openivm.spark.commands

import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{MvCatalog, PathInputs}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

import java.io.File

/** DML interception never sees the writes to a Delta table read by path, so such an input reads its own log. */
class PathInputInterceptSpec extends IvmParitySpecBase("path-input-int") with InterceptMode {

  private def at(folder: String): String = new File(s"$warehouseDir/external/$folder").getAbsolutePath

  private def table(path: String)(rows: String): Unit = {
    spark.sql(s"CREATE TABLE delta.`$path` (id INT, v INT) USING DELTA")
    spark.sql(s"INSERT INTO delta.`$path` VALUES $rows")
    ()
  }

  private def messages(error: Throwable): String =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).map(e => String.valueOf(e.getMessage)).mkString(" | ")

  it("reads a path from its own Delta log, whoever writes it") {
    val events = at("pii_events")
    table(events)("(1, 10), (2, 20)")
    val query = s"SELECT id, v FROM DELTA.`$events` WHERE v > 0"
    sql(s"CREATE MATERIALIZED VIEW pii_events_mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("pii_events_mv")).get
    DeltaInputs.recordedPolicies(meta).map { case (name, policy) => name -> (policy.mode -> policy.skip) } shouldBe
      Map(PathInputs.name(DeltaLog.forTable(spark, events).dataPath) -> ("log" -> false))

    spark.sql(s"UPDATE delta.`$events` SET v = 11 WHERE id = 1")
    spark.createDataFrame(Seq((3, 30))).toDF("id", "v").write.format("delta").mode("append").save(events)
    refreshMv("pii_events_mv")
    assertMvCorrect("pii_events_mv", query)
  }

  it("refuses to make a FULL view over a path incremental") {
    val ledger = at("pii_ledger")
    table(ledger)("(1, 10)")
    val query = s"SELECT id, v FROM DELTA.`$ledger`"
    sql(s"CREATE MATERIALIZED VIEW pii_full_mv REFRESH POLICY FULL AS $query")
    spark.sql(s"INSERT INTO delta.`$ledger` VALUES (2, 20)")
    refreshMv("pii_full_mv")
    assertMvCorrect("pii_full_mv", query)

    val refused = messages(intercept[Exception](sql("ALTER MATERIALIZED VIEW pii_full_mv SET REFRESH POLICY AUTO")))
    refused should (include("intercept") and include(s"delta.`file:$ledger`"))
  }
}
