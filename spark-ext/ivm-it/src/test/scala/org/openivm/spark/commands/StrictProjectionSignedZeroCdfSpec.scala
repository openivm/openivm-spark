package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A STRICT projection of a keyed STRICT window keeps the sign of zero of every copy when
  * a lookup-only change rewrites a window partition. Every name uses the `spz_` prefix.
  */
class StrictProjectionSignedZeroCdfSpec extends IvmParitySpecBase("strict-projection-signed-zero") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false", FeatureGate.QueryLogEnabledKey -> "true")

  private val hash = "0123456789abcdef0123456789abcdef"

  it("keeps -0.0 payloads of a keyed window after a lookup-only change") {
    sql("CREATE TABLE spz_facts (id INT, grp INT, x DOUBLE) USING DELTA")
    sql("CREATE TABLE spz_labels (grp INT, label STRING, rev INT) USING DELTA")
    sql("""INSERT INTO spz_facts VALUES (1, 1, CAST('-0.0' AS DOUBLE)), (2, 1, CAST('-0.0' AS DOUBLE)),
          |(3, 1, 2.5), (4, 2, 0.0)""".stripMargin)
    sql("INSERT INTO spz_labels VALUES (1, 'a', 1), (2, 'b', 1)")
    val parent =
      """WITH facts AS (SELECT grp, x, COUNT(*) OVER (PARTITION BY grp) AS n FROM spz_facts),
        |labels AS (SELECT grp, label, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY rev DESC, label) AS rn
        |  FROM spz_labels)
        |SELECT f.grp, f.x, l.label, f.n FROM facts f LEFT JOIN labels l ON f.grp = l.grp AND l.rn = 1""".stripMargin
    sql(s"""CREATE MATERIALIZED VIEW spz_window
           |TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')
           |REFRESH POLICY INCREMENTAL STRICT AS $parent""".stripMargin)
    val child = "SELECT grp, x, label, n FROM spz_window"
    sql(s"CREATE MATERIALIZED VIEW spz_child REFRESH POLICY INCREMENTAL STRICT AS $child")
    sql("UPDATE spz_labels SET label = 'c' WHERE grp = 1")
    val receipt = sql(s"REFRESH MATERIALIZED VIEW spz_window EXPECT QUERY HASH '$hash' IF EXISTS").head()
    receipt.getAs[String]("outcome") shouldBe "incremental_executed"
    // The compiler now derives grp from both feeds. Only the changed lookup group may be replaced.
    val replacements = sql("SHOW OPENIVM QUERY LOG")
      .collect()
      .filter(row =>
        row.getAs[String]("view_name").endsWith("spz_window") &&
          row.getAs[String]("category") == "rewritten_stmt"
      )
      .map(_.getAs[String]("sql_text"))
      .filter(_.contains("REPLACE WHERE"))
    replacements should have length 1
    replacements.head should include("REPLACE WHERE (grp IN (1))")
    replacements.head.trim should endWith("WHERE (grp IN (1))")
    refreshMv("spz_child")
    // Spark compares -0.0 and 0.0 as equal, so compare the text that shows the sign.
    def text(query: String) = spark.sql(s"SELECT grp, CAST(x AS STRING) AS x, label, n FROM ($query)")

    val stored   = text("SELECT * FROM spz_child")
    val expected = text(parent)
    stored.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(stored).count() shouldBe 0L
  }
}
