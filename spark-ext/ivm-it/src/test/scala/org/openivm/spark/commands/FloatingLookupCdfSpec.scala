package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class FloatingLookupCdfSpec extends IvmParitySpecBase("floating-lookup") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  private def refresh(view: String) =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def quiet(view: String): Unit = {
    val before = mvDataVersion(view)
    refresh(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
    mvDataVersion(view) shouldBe before
  }

  it("removes and restores the NULL extension on a DOUBLE equality with duplicate matches") {
    sql("CREATE TABLE flc_facts (id INT, k DOUBLE, amt INT) USING DELTA")
    sql("CREATE TABLE flc_rates (k DOUBLE, label STRING) USING DELTA")
    sql("INSERT INTO flc_facts VALUES (1,1.5D,10),(2,2.5D,20),(3,NULL,30)")
    sql("INSERT INTO flc_rates VALUES (1.5D,'A')")
    val body = "SELECT f.id,f.amt,l.label FROM flc_facts f LEFT JOIN flc_rates l ON f.k=l.k"
    sql(s"CREATE MATERIALIZED VIEW flc_sales $strict AS $body")
    def check(dml: String): Unit = {
      sql(dml)
      refresh("flc_sales").getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect("flc_sales", body)
    }
    check("INSERT INTO flc_facts VALUES (4,1.5D,40)")
    check("INSERT INTO flc_rates VALUES (2.5D,'B'),(2.5D,'B'),(NULL,'ignored')")
    check("UPDATE flc_rates SET label='B2' WHERE k=2.5D")
    check("DELETE FROM flc_rates WHERE k=1.5D")
    quiet("flc_sales")
  }

  it("matches FLOAT equality classes without normalizing stored values when only the native key owns the rows") {
    restartSpark(extraSparkConf + (LeftJoinAffectedKeys.EnabledKey -> "true"))
    sql("CREATE TABLE flc_keys (k FLOAT) USING DELTA")
    sql("CREATE TABLE flc_names (k FLOAT, label STRING) USING DELTA")
    sql("""INSERT INTO flc_keys VALUES
          |(CAST('-0.0' AS FLOAT)),(0.0),(CAST('NaN' AS FLOAT)),(NULL),(1.5)""".stripMargin)
    sql("INSERT INTO flc_names VALUES (1.5,'unchanged')")
    val body = "SELECT f.k AS x, l.k AS y, l.label FROM flc_keys f LEFT JOIN flc_names l ON f.k <=> l.k"
    sql(s"CREATE MATERIALIZED VIEW flc_matches $strict AS $body")
    val before = mvDataVersion("flc_matches")
    def check(dml: String): Unit = {
      sql(dml)
      val row = refresh("flc_matches")
      row.getAs[String]("outcome") shouldBe "incremental_executed"
      row.getAs[String]("reason") shouldBe "left_join_affected_keys"
      val projection = "CAST(x AS STRING), CAST(y AS STRING), label"
      val actual     = sql(s"SELECT $projection FROM flc_matches")
      val expected   = sql(s"SELECT $projection FROM ($body) q")
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    }
    check("""INSERT INTO flc_names VALUES
            |(CAST('-0.0' AS FLOAT),'zero'),(CAST('NaN' AS FLOAT),'nan'),(NULL,'missing')""".stripMargin)
    check("UPDATE flc_names SET k=CAST('0.0' AS FLOAT) WHERE label='zero'")
    check("DELETE FROM flc_names WHERE label<>'unchanged'")
    quiet("flc_matches")
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", before + 1)
      .load(mvDataLocation("flc_matches"))
      .where("x = 1.5")
      .count() shouldBe 0L
  }
}
