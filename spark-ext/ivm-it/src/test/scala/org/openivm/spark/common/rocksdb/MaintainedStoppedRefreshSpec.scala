package org.openivm.spark.common.rocksdb

import java.io.IOException

import org.openivm.spark.commands.CommandConcurrencyInjection

/** The product's maintenance runs OPTIMIZE and VACUUM on every table of a project's database between runs, so a view's
  * own table gains commits that no refresh tagged. A STRICT refresh that commits its final write and then loses its
  * publication must still be published, or restored and replayed, by the next run's REFRESH.
  */
class MaintainedStoppedRefreshSpec extends StrictRefreshLagSpecBase("maintained-stopped-refresh") {
  // Product refreshes mark their final write, and Fabric logs VACUUM in the table's history.
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf - unmarkedRefreshes + ("spark.databricks.delta.vacuum.logging.enabled" -> "true")

  private def vacuumTarget(view: String): Unit = {
    val location = meta(view).location
    val before   = mvDataVersion(view)
    spark.sql(s"VACUUM delta.`$location` RETAIN 168 HOURS").collect()
    mvDataVersion(view) should be > before
  }

  private def setUp(prefix: String): (String, String, String, String) = {
    val src    = s"default.${prefix}_src"
    val view   = s"${prefix}_v"
    val reader = s"${prefix}_r"
    val body   = s"SELECT g, COUNT(*) AS n, SUM(x) AS s FROM $src GROUP BY g"
    sql(s"CREATE TABLE $src (g INT, x INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10)")
    strict(view, body)
    strict(reader, s"SELECT COUNT(*) AS groups, SUM(n) AS rows_total FROM $view")
    (src, view, reader, body)
  }

  private def readerOracle(src: String): String =
    s"SELECT COUNT(DISTINCT g) AS groups, COUNT(*) AS rows_total FROM $src"

  it("publishes a refresh lost after VACUUM of the view's table ran between runs") {
    val (src, view, reader, body) = setUp("msr_a")
    vacuumTarget(view)
    sql(s"INSERT INTO $src VALUES (1, 5), (2, 7)")
    losePublication(view)
    coldStart()
    refreshMv(view)
    assertMvCorrect(view, body)
    refreshMv(reader)
    assertMvCorrect(reader, readerOracle(src))
  }

  it("publishes a refresh that dbt retries in the same application after a transient failure past its write") {
    val (src, view, reader, body) = setUp("msr_b")
    vacuumTarget(view)
    sql(s"INSERT INTO $src VALUES (1, 5), (2, 7)")
    val transient = new IOException("Injected transient storage failure after the target write")
    val failure = intercept[Exception] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(throw transient)(refreshMv(view))
    }
    Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).toList should contain(transient)
    refreshMv(view)
    assertMvCorrect(view, body)
    refreshMv(reader)
    assertMvCorrect(reader, readerOracle(src))
  }

  it("publishes a refresh lost before VACUUM of the view's table ran, in the next application") {
    val (src, view, reader, body) = setUp("msr_c")
    sql(s"INSERT INTO $src VALUES (1, 5), (2, 7)")
    losePublication(view)
    vacuumTarget(view)
    coldStart()
    refreshMv(view)
    assertMvCorrect(view, body)
    refreshMv(reader)
    assertMvCorrect(reader, readerOracle(src))
  }

  it("publishes two lost refreshes in a row with VACUUM of the view's table between runs") {
    val (src, view, reader, body) = setUp("msr_d")
    sql(s"INSERT INTO $src VALUES (1, 5)")
    losePublication(view)
    vacuumTarget(view)
    coldStart()
    sql(s"INSERT INTO $src VALUES (2, 7)")
    losePublication(view)
    vacuumTarget(view)
    coldStart()
    refreshMv(view)
    assertMvCorrect(view, body)
    refreshMv(reader)
    assertMvCorrect(reader, readerOracle(src))
  }
}
