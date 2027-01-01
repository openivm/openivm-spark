package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ScalarCountProductCdfSpec extends IvmParitySpecBase("scalar-count-product") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.ProfileRefreshKey -> "true")

  it("advances exposed global counts across empty inputs, signed changes and clock ticks") {
    sql("CREATE TABLE product_left(k INT) USING DELTA")
    sql("CREATE TABLE product_right(k INT) USING DELTA")
    sql("INSERT INTO product_left VALUES (1),(1),(NULL)")
    val text = """WITH row_counts AS (
      |SELECT a.n AS left_n, b.n AS right_n, c.distinct_k,
      |       CASE WHEN a.n = b.n THEN 'even' ELSE 'odd' END AS flag
      |FROM (SELECT count(*) n FROM product_left) a
      |CROSS JOIN (SELECT count(1) n FROM product_right) b
      |CROSS JOIN (SELECT count(distinct k) distinct_k FROM product_left) c)
      |SELECT flag, cast(right_n AS BIGINT) AS num_right, current_timestamp() AS ts,
      |left_n AS num_left,distinct_k FROM row_counts""".stripMargin
    val view = "product_summary"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $text")
    val child     = "product_consumer"
    val projected = s"SELECT num_left, num_right, distinct_k FROM $view"
    sql(s"CREATE MATERIALIZED VIEW $child REFRESH POLICY INCREMENTAL STRICT AS $projected")
    val name    = spark.sessionState.sqlParser.parseTableIdentifier(view)
    val log     = org.openivm.spark.common.DeltaTableVersion.deltaLogOption(spark, mvDataLocation(view)).get
    var indexed = 0
    def check(): Unit = {
      // Spark 3.5 can omit the checksum. These versions must use the regular writer.
      if (LockedDeltaScan.committedFiles(log.update(), spark.sessionState.conf, whole = false).isDefined) indexed += 1
      refreshMv(view)
      val meta    = MvCatalog.lookup(spark, name).get
      val instant = java.time.Instant.parse(meta.properties(ClockedCdf.Property).takeWhile(_ != '|'))
      val micros  = org.apache.spark.sql.catalyst.util.DateTimeUtils.instantToMicros(instant)
      assertMvCorrect(view, text.replace("current_timestamp()", s"timestamp_micros($micros)"))
      refreshMv(child)
      assertMvCorrect(child, projected)
    }
    sql("INSERT INTO product_right VALUES (1),(NULL),(NULL)")
    check()
    sql("UPDATE product_left SET k=2 WHERE k=1")
    sql("DELETE FROM product_right WHERE k IS NULL")
    check()
    sql("DELETE FROM product_left")
    check()
    check()
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(view))
    steps.count(_.stepName == "scalar_count_product") shouldBe 4
    if (spark.version.startsWith("4.")) indexed should be > 0
    steps.count(_.stepName == "terminal_file_replacement") shouldBe indexed
    steps.exists(_.stepName == "change_images_netted") shouldBe false

    def accepts(left: String, outer: String): Boolean = {
      val query = sql(
        s"SELECT $outer, current_timestamp() AS ts FROM ($left) a CROSS JOIN (SELECT MAX(k) m FROM product_right) b"
      )
      ScalarCountProduct
        .plan(
          spark,
          query.queryExecution.analyzed,
          Seq("default.product_left", "default.product_right"),
          java.time.Instant.now()
        )
        .nonEmpty
    }
    accepts("SELECT COUNT(*) n FROM product_left", "n + 1 AS n") shouldBe false
    accepts("SELECT COUNT(k) n FROM product_left", "n") shouldBe false
    accepts("SELECT COUNT(*) n FROM product_left WHERE k > 0", "n") shouldBe false
    accepts("SELECT COUNT(*) n FROM product_left GROUP BY k", "n") shouldBe false
  }
}
