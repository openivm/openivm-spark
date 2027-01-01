package org.openivm.spark.common.rocksdb

/** A REFRESH that only advances its view's source cursors, such as one after an OPTIMIZE of its input, writes nothing
  * to the view's table. When its publication fails and dbt's retry of the same statement then writes rows that new
  * source commits brought, the retry starts from cursors no generation recorded. If its publication is lost as well,
  * the next application must still recover the view. It must also recover two lost refreshes whose input a later
  * replacement on the same log gave another table ID.
  */
class NoopAdvanceLostPublicationSpec extends StrictRefreshLagSpecBase("noop-advance-lost-publication") {
  override protected def extraSparkConf: Map[String, String] = super.extraSparkConf - unmarkedRefreshes

  it("recovers a retried refresh whose first attempt only advanced cursors, after both lost their publication") {
    val src  = "default.nalp_src"
    val view = "nalp_v"
    val body = s"SELECT g, COUNT(*) AS n, SUM(x) AS s FROM $src GROUP BY g"
    sql(s"CREATE TABLE $src (g INT, x INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10)")
    sql(s"INSERT INTO $src VALUES (2, 20)")
    strict(view, body)
    val before = mvDataVersion(view)
    // Maintenance of the input: the refresh only advances its cursor past it, and that state is not published.
    spark.sql(s"OPTIMIZE $src").collect()
    losePublication(view)
    mvDataVersion(view) shouldBe before
    // New rows arrive before dbt retries the statement; the retry writes them and its publication is lost too.
    sql(s"INSERT INTO $src VALUES (1, 5)")
    losePublication(view)
    mvDataVersion(view) should be > before
    coldStart()
    refreshMv(view)
    assertMvCorrect(view, body)
  }

  it("recovers two lost refreshes after their input was replaced on the same log") {
    val src  = "default.nalp_replaced"
    val view = "nalp_rv"
    val body = s"SELECT g, COUNT(*) AS n, SUM(x) AS s FROM $src GROUP BY g"
    sql(s"CREATE TABLE $src (g INT, x INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10)")
    strict(view, body)
    sql(s"INSERT INTO $src VALUES (2, 20)")
    losePublication(view)
    sql(s"INSERT INTO $src VALUES (1, 5)")
    losePublication(view)
    // The replacement gives the input another table ID, which the history the lost refreshes recorded doesn't have.
    sql(
      s"CREATE OR REPLACE TABLE $src USING DELTA AS " +
        "SELECT * FROM VALUES (1, 10), (2, 20), (1, 5), (3, 30) AS t(g, x)"
    )
    coldStart()
    refreshMv(view)
    assertMvCorrect(view, body)
  }
}
