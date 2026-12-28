package org.openivm.spark.parity

import org.openivm.spark.parity.base.IvmParitySpecBase

/** Window partitions whose keys a SQL literal cannot name exactly: the two zeros of a
  * DOUBLE, a FLOAT that is not a decimal, text with backslashes or quotes, and timestamps
  * read in a session zone other than the JVM zone. Every name uses the `wxk_` prefix.
  */
abstract class WindowExactKeyScenarios extends IvmParitySpecBase("window-exact-key") {
  self: org.openivm.spark.parity.base.IvmParityMode =>

  /** An AUTO and a STRICT view of `body`, which take different refresh paths. */
  private def createViews(name: String, body: String): Seq[String] =
    Seq(name -> "", s"${name}_s" -> "REFRESH POLICY INCREMENTAL STRICT").map { case (view, policy) =>
      sql(s"CREATE MATERIALIZED VIEW $view $policy AS $body")
      view
    }

  private def refreshAndCheck(views: Seq[String], body: String): Unit =
    views.foreach { view =>
      refreshMv(view)
      withClue(view) { assertMvCorrect(view, body) }
    }

  describe("floating-point partition keys") {
    it("replaces every row of a partition that holds -0.0") {
      sql("CREATE TABLE wxk_zero (id INT, fk DOUBLE, amt INT) USING DELTA")
      sql("""INSERT INTO wxk_zero VALUES (1, CAST('-0.0' AS DOUBLE), 3), (2, 1.0, 5),
            |(3, CAST('-0.0' AS DOUBLE), 1)""".stripMargin)
      val body = """SELECT id, fk, amt, ROW_NUMBER() OVER (PARTITION BY fk ORDER BY amt, id) AS rn,
                   |COUNT(*) OVER (PARTITION BY fk) AS n FROM wxk_zero""".stripMargin
      val views = createViews("wxk_zero_mv", body)
      sql("UPDATE wxk_zero SET amt = 9 WHERE id = 1")
      refreshAndCheck(views, body)
      sql("INSERT INTO wxk_zero VALUES (4, CAST('-0.0' AS DOUBLE), 7), (5, 0.0, 2)")
      refreshAndCheck(views, body)
      sql("DELETE FROM wxk_zero WHERE id = 3")
      refreshAndCheck(views, body)
    }

    it("refreshes a FLOAT partition whose key has no exact decimal form") {
      sql("CREATE TABLE wxk_float (id INT, fk FLOAT, amt INT) USING DELTA")
      sql("""INSERT INTO wxk_float VALUES (1, CAST(0.1 AS FLOAT), 3), (2, CAST(0.1 AS FLOAT), 5),
            |(3, CAST(2.5 AS FLOAT), 1)""".stripMargin)
      val body = """SELECT id, fk, amt, COUNT(*) OVER (PARTITION BY fk) AS n,
                   |SUM(amt) OVER (PARTITION BY fk) AS s FROM wxk_float""".stripMargin
      val views = createViews("wxk_float_mv", body)
      sql("UPDATE wxk_float SET amt = 9 WHERE id = 1")
      refreshAndCheck(views, body)
    }
  }

  describe("text and timestamp partition keys") {
    it("replaces only the changed partition for keys with escapes and quotes") {
      sql("CREATE TABLE wxk_text (id INT, k STRING, amt INT) USING DELTA")
      // A DataFrame write stores these bytes exactly, without SQL string escaping.
      val keys    = Seq("C:\\temp\\new", "line\\nnext", "end\\", "o'brien", "\\u0041x", "Ax")
      val session = spark
      import session.implicits._
      keys.zipWithIndex
        .flatMap { case (key, i) => Seq((2 * i + 1, key, 3), (2 * i + 2, key, 5)) }
        .toDF("id", "k", "amt")
        .write
        .format("delta")
        .mode("append")
        .saveAsTable("wxk_text")
      val body = """SELECT id, k, amt, COUNT(*) OVER (PARTITION BY k) AS n,
                   |SUM(amt) OVER (PARTITION BY k) AS s FROM wxk_text""".stripMargin
      val views = createViews("wxk_text_mv", body)
      keys.indices.foreach { i =>
        sql(s"UPDATE wxk_text SET amt = amt + 10 WHERE id = ${2 * i + 1}")
        withClue(keys(i)) { refreshAndCheck(views, body) }
      }
    }

    it("replaces timestamp partitions read in a session zone other than the JVM zone") {
      val jvm  = java.util.TimeZone.getDefault.getID
      val zone = if (jvm == "America/Los_Angeles") "Asia/Kolkata" else "America/Los_Angeles"
      spark.conf.set("spark.sql.session.timeZone", zone)
      try {
        sql("CREATE TABLE wxk_ts (id INT, ts TIMESTAMP, amt INT) USING DELTA")
        sql("""INSERT INTO wxk_ts VALUES (1, TIMESTAMP '2026-03-01 10:00:00', 3),
              |(2, TIMESTAMP '2026-03-01 10:00:00', 5), (3, TIMESTAMP '2026-03-01 18:00:00', 7),
              |(4, TIMESTAMP '2026-03-02 02:00:00', 1)""".stripMargin)
        val body = """SELECT id, ts, amt, COUNT(*) OVER (PARTITION BY ts) AS n,
                     |SUM(amt) OVER (PARTITION BY ts) AS s FROM wxk_ts""".stripMargin
        val views = createViews("wxk_ts_mv", body)
        sql("UPDATE wxk_ts SET amt = 9 WHERE id = 1")
        refreshAndCheck(views, body)
        sql("INSERT INTO wxk_ts VALUES (5, TIMESTAMP '2026-03-01 10:00:00', 4)")
        refreshAndCheck(views, body)
        sql("DELETE FROM wxk_ts WHERE id = 3")
        refreshAndCheck(views, body)
      } finally spark.conf.unset("spark.sql.session.timeZone")
    }
  }
}
