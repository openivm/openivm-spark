package org.openivm.spark.parity

import org.openivm.spark.parity.base.IvmParitySpecBase

import org.openivm.spark.common.{MvCatalog, RefreshTypeCode}

/** Semi- and anti-joins without aggregation: `EXISTS`, `NOT EXISTS`, `IN`, `NOT IN`, `LEFT SEMI JOIN` and
  * `LEFT ANTI JOIN`. CREATE writes each one as a join of the table it filters to the distinct keys of its subquery,
  * which the compiler maintains as `SIMPLE_PROJECTION`, or as `GROUP_RECOMPUTE` for a `NOT IN` over columns that can
  * be NULL, so a refresh applies only the changes on either side. Each test changes one or both sides, refreshes, and
  * compares the view with its query by bidirectional `EXCEPT ALL`.
  */
abstract class SemiAntiScenarios extends IvmParitySpecBase("semi-anti") {
  self: org.openivm.spark.parity.base.IvmParityMode =>

  /** Looks up the recorded refresh type for `name` via the MV catalog. */
  protected def mvRefreshType(name: String): Int = {
    val id = spark.sessionState.sqlParser.parseTableIdentifier(name)
    MvCatalog.lookup(spark, id).getOrElse(fail(s"MV $name not found in catalog")).refreshType
  }

  // ── Test 1: WHERE EXISTS subquery ────────────────────────────────────────

  describe("(1) WHERE EXISTS subquery") {
    it("refreshes correctly after INSERTs on both sides") {
      sql("CREATE TABLE IF NOT EXISTS sa_gods_1(uid INT, name STRING) USING DELTA")
      sql("CREATE TABLE IF NOT EXISTS sa_pay_1(from_uid INT, amt INT) USING DELTA")
      sql("INSERT INTO sa_gods_1 VALUES (1, 'Zeus'), (2, 'Hera'), (3, 'Ares')")
      sql("INSERT INTO sa_pay_1 VALUES (1, 100), (3, 50)")

      val viewBody =
        "SELECT * FROM sa_gods_1 g WHERE EXISTS " +
          "(SELECT 1 FROM sa_pay_1 p WHERE p.from_uid = g.uid)"
      sql(s"CREATE MATERIALIZED VIEW mv_sa_1 AS $viewBody")

      mvRefreshType("mv_sa_1") shouldBe RefreshTypeCode.SimpleProjection
      assertMvCorrect("mv_sa_1", viewBody)

      sql("INSERT INTO sa_gods_1 VALUES (4, 'Athena')")
      sql("INSERT INTO sa_pay_1 VALUES (4, 25)")
      refreshMv("mv_sa_1")
      assertMvCorrect("mv_sa_1", viewBody)
    }
  }

  // ── Test 2: WHERE NOT EXISTS subquery ────────────────────────────────────

  describe("(2) WHERE NOT EXISTS subquery") {
    it("refreshes correctly after INSERTs on both sides") {
      sql("CREATE TABLE IF NOT EXISTS sa_gods_2(uid INT, name STRING) USING DELTA")
      sql("CREATE TABLE IF NOT EXISTS sa_pay_2(from_uid INT, amt INT) USING DELTA")
      sql("INSERT INTO sa_gods_2 VALUES (1, 'Zeus'), (2, 'Hera'), (3, 'Ares')")
      sql("INSERT INTO sa_pay_2 VALUES (1, 100)")

      val viewBody =
        "SELECT * FROM sa_gods_2 g WHERE NOT EXISTS " +
          "(SELECT 1 FROM sa_pay_2 p WHERE p.from_uid = g.uid)"
      sql(s"CREATE MATERIALIZED VIEW mv_sa_2 AS $viewBody")

      mvRefreshType("mv_sa_2") shouldBe RefreshTypeCode.SimpleProjection
      assertMvCorrect("mv_sa_2", viewBody)

      // Add a new god (no payment) and a payment for an existing god — both
      // should flip visibility in the MV.
      sql("INSERT INTO sa_gods_2 VALUES (4, 'Athena')")
      sql("INSERT INTO sa_pay_2 VALUES (2, 5)")
      refreshMv("mv_sa_2")
      assertMvCorrect("mv_sa_2", viewBody)
    }
  }

  // ── Test 3: WHERE IN subquery ────────────────────────────────────────────
  // IN (subquery) is a semi-join on the IN value.

  describe("(3) WHERE IN subquery") {
    it("refreshes correctly after INSERTs on both sides") {
      sql("CREATE TABLE IF NOT EXISTS sa_gods_3(uid INT, name STRING) USING DELTA")
      sql("CREATE TABLE IF NOT EXISTS sa_pay_3(from_uid INT, amt INT) USING DELTA")
      sql("INSERT INTO sa_gods_3 VALUES (1, 'Zeus'), (2, 'Hera'), (3, 'Ares')")
      sql("INSERT INTO sa_pay_3 VALUES (1, 100), (2, 50)")

      val viewBody =
        "SELECT * FROM sa_gods_3 WHERE uid IN (SELECT from_uid FROM sa_pay_3)"
      sql(s"CREATE MATERIALIZED VIEW mv_sa_3 AS $viewBody")

      mvRefreshType("mv_sa_3") shouldBe RefreshTypeCode.SimpleProjection
      assertMvCorrect("mv_sa_3", viewBody)

      sql("INSERT INTO sa_gods_3 VALUES (4, 'Athena')")
      sql("INSERT INTO sa_pay_3 VALUES (4, 1), (3, 7)")
      refreshMv("mv_sa_3")
      assertMvCorrect("mv_sa_3", viewBody)
    }
  }

  // ── Test 4: WHERE NOT IN subquery (NULL-safe RIGHT) ──────────────────────
  // Standard SQL semantics: NOT IN (subq) returns no rows whenever the
  // subquery emits any NULL.  To keep the MV non-empty, we filter NULLs out
  // of the RIGHT side here; Test 11 covers the NULL-poisons-NOT-IN gotcha.

  describe("(4) WHERE NOT IN subquery (NULL-filtered right)") {
    it("refreshes correctly after INSERTs on both sides") {
      sql("CREATE TABLE IF NOT EXISTS sa_gods_4(uid INT, name STRING) USING DELTA")
      sql("CREATE TABLE IF NOT EXISTS sa_pay_4(from_uid INT, amt INT) USING DELTA")
      sql("INSERT INTO sa_gods_4 VALUES (1, 'Zeus'), (2, 'Hera'), (3, 'Ares')")
      sql("INSERT INTO sa_pay_4 VALUES (1, 100)")

      val viewBody =
        "SELECT * FROM sa_gods_4 WHERE uid NOT IN " +
          "(SELECT from_uid FROM sa_pay_4 WHERE from_uid IS NOT NULL)"
      sql(s"CREATE MATERIALIZED VIEW mv_sa_4 AS $viewBody")

      mvRefreshType("mv_sa_4") shouldBe RefreshTypeCode.GroupRecompute
      assertMvCorrect("mv_sa_4", viewBody)

      sql("INSERT INTO sa_gods_4 VALUES (4, 'Athena')")
      sql("INSERT INTO sa_pay_4 VALUES (3, 25)")
      refreshMv("mv_sa_4")
      assertMvCorrect("mv_sa_4", viewBody)
    }
  }

  // ── Test 5: LEFT SEMI JOIN syntax ────────────────────────────────────────
  // Verifies the Spark↔DuckDB syntax bridge: `LEFT SEMI JOIN` is the documented
  // Spark spelling but DuckDB only accepts bare `SEMI JOIN`.
  // `OpenIvmCompiler.normalizeSparkSqlForDuckdb` strips the `LEFT` prefix
  // before sending the view body to DuckDB.

  describe("(5) LEFT SEMI JOIN syntax") {
    it("refreshes correctly after INSERTs on both sides") {
      sql("CREATE TABLE IF NOT EXISTS sa_gods_5(uid INT, name STRING) USING DELTA")
      sql("CREATE TABLE IF NOT EXISTS sa_pay_5(from_uid INT, amt INT) USING DELTA")
      sql("INSERT INTO sa_gods_5 VALUES (1, 'Zeus'), (2, 'Hera'), (3, 'Ares')")
      sql("INSERT INTO sa_pay_5 VALUES (1, 100), (1, 200), (3, 50)")

      val viewBody =
        "SELECT g.* FROM sa_gods_5 g LEFT SEMI JOIN sa_pay_5 p ON g.uid = p.from_uid"
      sql(s"CREATE MATERIALIZED VIEW mv_sa_5 AS $viewBody")

      mvRefreshType("mv_sa_5") shouldBe RefreshTypeCode.SimpleProjection
      assertMvCorrect("mv_sa_5", viewBody)

      sql("INSERT INTO sa_gods_5 VALUES (4, 'Athena')")
      sql("INSERT INTO sa_pay_5 VALUES (4, 7)")
      refreshMv("mv_sa_5")
      assertMvCorrect("mv_sa_5", viewBody)
    }
  }

  // ── Test 6: LEFT ANTI JOIN syntax ────────────────────────────────────────
  // Same syntax-bridge path as Test 5 (verified through the normalizer).

  describe("(6) LEFT ANTI JOIN syntax") {
    it("refreshes correctly after INSERTs on both sides") {
      sql("CREATE TABLE IF NOT EXISTS sa_gods_6(uid INT, name STRING) USING DELTA")
      sql("CREATE TABLE IF NOT EXISTS sa_pay_6(from_uid INT, amt INT) USING DELTA")
      sql("INSERT INTO sa_gods_6 VALUES (1, 'Zeus'), (2, 'Hera'), (3, 'Ares')")
      sql("INSERT INTO sa_pay_6 VALUES (1, 100)")

      val viewBody =
        "SELECT g.* FROM sa_gods_6 g LEFT ANTI JOIN sa_pay_6 p ON g.uid = p.from_uid"
      sql(s"CREATE MATERIALIZED VIEW mv_sa_6 AS $viewBody")

      mvRefreshType("mv_sa_6") shouldBe RefreshTypeCode.SimpleProjection
      assertMvCorrect("mv_sa_6", viewBody)

      sql("INSERT INTO sa_gods_6 VALUES (4, 'Athena')")
      sql("INSERT INTO sa_pay_6 VALUES (2, 5), (3, 10)")
      refreshMv("mv_sa_6")
      assertMvCorrect("mv_sa_6", viewBody)
    }
  }

  // ── Test 7: RIGHT-side INSERT flips a left tuple invisible → visible ─────
  // A right-side INSERT alone must make a left tuple visible.

  describe("(7) RIGHT-side INSERT flips a left tuple invisible → visible") {
    it("MV reflects the new visibility after refresh") {
      sql("CREATE TABLE IF NOT EXISTS sa_gods_7(uid INT, name STRING) USING DELTA")
      sql("CREATE TABLE IF NOT EXISTS sa_pay_7(from_uid INT, amt INT) USING DELTA")
      sql("INSERT INTO sa_gods_7 VALUES (1, 'Zeus'), (2, 'Hera'), (3, 'Ares')")
      sql("INSERT INTO sa_pay_7 VALUES (1, 100)")

      val viewBody =
        "SELECT g.* FROM sa_gods_7 g WHERE EXISTS " +
          "(SELECT 1 FROM sa_pay_7 p WHERE p.from_uid = g.uid)"
      sql(s"CREATE MATERIALIZED VIEW mv_sa_7 AS $viewBody")

      mvRefreshType("mv_sa_7") shouldBe RefreshTypeCode.SimpleProjection

      // Pre-state: only uid=1 should be visible.
      assertMvCorrect("mv_sa_7", viewBody)
      spark.table("mv_sa_7").count() shouldBe 1L

      // Add a payment for uid=2 — flips Hera from invisible → visible.
      sql("INSERT INTO sa_pay_7 VALUES (2, 50)")
      refreshMv("mv_sa_7")
      assertMvCorrect("mv_sa_7", viewBody)
      spark.table("mv_sa_7").count() shouldBe 2L
    }
  }

  // ── Test 8: RIGHT-side DELETE flips a left tuple visible → invisible ─────
  // Removing the last matching right-row must drop the left tuple from the MV.

  describe("(8) RIGHT-side DELETE flips a left tuple visible → invisible (last match removed)") {
    it("MV drops the left tuple after the last matching right row is deleted") {
      sql("CREATE TABLE IF NOT EXISTS sa_gods_8(uid INT, name STRING) USING DELTA")
      sql("CREATE TABLE IF NOT EXISTS sa_pay_8(from_uid INT, amt INT) USING DELTA")
      sql("INSERT INTO sa_gods_8 VALUES (1, 'Zeus'), (2, 'Hera')")
      sql("INSERT INTO sa_pay_8 VALUES (1, 100), (2, 50)")

      val viewBody =
        "SELECT g.* FROM sa_gods_8 g LEFT SEMI JOIN sa_pay_8 p ON g.uid = p.from_uid"
      sql(s"CREATE MATERIALIZED VIEW mv_sa_8 AS $viewBody")

      mvRefreshType("mv_sa_8") shouldBe RefreshTypeCode.SimpleProjection
      assertMvCorrect("mv_sa_8", viewBody)
      spark.table("mv_sa_8").count() shouldBe 2L

      sql("DELETE FROM sa_pay_8 WHERE from_uid = 2")
      refreshMv("mv_sa_8")
      assertMvCorrect("mv_sa_8", viewBody)
      spark.table("mv_sa_8").count() shouldBe 1L
    }
  }

  // ── Test 9: Multiple matches per left tuple ──────────────────────────────
  // Removing ONE of N matches must NOT drop the left tuple — only when the
  // last match is removed should the row flip invisible.

  describe("(9) Multiple matches per left tuple — partial vs full retraction") {
    it("partial RIGHT-side DELETE keeps the row; final DELETE drops it") {
      sql("CREATE TABLE IF NOT EXISTS sa_gods_9(uid INT, name STRING) USING DELTA")
      sql("CREATE TABLE IF NOT EXISTS sa_pay_9(pid INT, from_uid INT, amt INT) USING DELTA")
      sql("INSERT INTO sa_gods_9 VALUES (1, 'Zeus'), (2, 'Hera')")
      // uid=1 has 3 payments, uid=2 has 1 payment
      sql(
        "INSERT INTO sa_pay_9 VALUES (10, 1, 100), (11, 1, 200), (12, 1, 300), (13, 2, 50)"
      )

      val viewBody =
        "SELECT g.* FROM sa_gods_9 g LEFT SEMI JOIN sa_pay_9 p ON g.uid = p.from_uid"
      sql(s"CREATE MATERIALIZED VIEW mv_sa_9 AS $viewBody")
      mvRefreshType("mv_sa_9") shouldBe RefreshTypeCode.SimpleProjection
      assertMvCorrect("mv_sa_9", viewBody)
      spark.table("mv_sa_9").count() shouldBe 2L

      // Remove one of three matches for uid=1 — still visible.
      sql("DELETE FROM sa_pay_9 WHERE pid = 10")
      refreshMv("mv_sa_9")
      assertMvCorrect("mv_sa_9", viewBody)
      spark.table("mv_sa_9").count() shouldBe 2L

      // Remove the remaining two — uid=1 must disappear.
      sql("DELETE FROM sa_pay_9 WHERE pid IN (11, 12)")
      refreshMv("mv_sa_9")
      assertMvCorrect("mv_sa_9", viewBody)
      spark.table("mv_sa_9").count() shouldBe 1L
    }
  }

  // ── Test 10: Batched DML on LEFT and RIGHT → single REFRESH ──────────────
  // Mirrors openivm/test/sql/semi_anti_join.test "batch conflicting changes
  // before one refresh".  Stresses delta consolidation: a single REFRESH
  // applies LEFT inserts, LEFT deletes, RIGHT inserts, and RIGHT deletes.

  describe("(10) Batched LEFT+RIGHT DML mix → single REFRESH") {
    it("one refresh reconciles inserts and deletes on both sides") {
      sql("CREATE TABLE IF NOT EXISTS sa_gods_10(uid INT, name STRING) USING DELTA")
      sql("CREATE TABLE IF NOT EXISTS sa_pay_10(pid INT, from_uid INT, amt INT) USING DELTA")
      sql(
        "INSERT INTO sa_gods_10 VALUES (1, 'Zeus'), (2, 'Hera'), (3, 'Ares'), (4, 'Apollo')"
      )
      // uid=1, uid=4 have payments; uid=2, uid=3 don't.
      sql("INSERT INTO sa_pay_10 VALUES (100, 1, 50), (101, 4, 75)")

      val viewBody =
        "SELECT g.* FROM sa_gods_10 g LEFT SEMI JOIN sa_pay_10 p ON g.uid = p.from_uid"
      sql(s"CREATE MATERIALIZED VIEW mv_sa_10 AS $viewBody")
      mvRefreshType("mv_sa_10") shouldBe RefreshTypeCode.SimpleProjection
      assertMvCorrect("mv_sa_10", viewBody)

      // Batch of mixed DML across LEFT and RIGHT, all consumed by ONE refresh.
      sql("INSERT INTO sa_pay_10 VALUES (102, 2, 10)")   // RIGHT insert: Hera flips ON
      sql("DELETE FROM sa_pay_10 WHERE pid = 101")       // RIGHT delete: Apollo flips OFF
      sql("INSERT INTO sa_gods_10 VALUES (5, 'Hermes')") // LEFT insert, no match
      sql("INSERT INTO sa_pay_10 VALUES (103, 5, 1)")    // RIGHT insert: Hermes flips ON
      sql("DELETE FROM sa_gods_10 WHERE uid = 1")        // LEFT delete: Zeus removed
      refreshMv("mv_sa_10")
      assertMvCorrect("mv_sa_10", viewBody)
    }
  }

  // ── Test 11: NULL in RIGHT poisons NOT IN ────────────────────────────────
  // Standard SQL: if the RIGHT-side of NOT IN contains a NULL, the predicate
  // is UNKNOWN for every LEFT row → no rows are returned.  This is a classic
  // SQL gotcha; the test pins the MV's behaviour to the base query's
  // behaviour, regardless of refresh strategy.

  describe("(11) NULL in RIGHT poisons NOT IN — MV is empty") {
    it("inserting a NULL into the right side empties the MV after refresh") {
      sql("CREATE TABLE IF NOT EXISTS sa_gods_11(uid INT, name STRING) USING DELTA")
      sql("CREATE TABLE IF NOT EXISTS sa_pay_11(from_uid INT, amt INT) USING DELTA")
      sql("INSERT INTO sa_gods_11 VALUES (1, 'Zeus'), (2, 'Hera'), (3, 'Ares')")
      sql("INSERT INTO sa_pay_11 VALUES (1, 100)")

      val viewBody =
        "SELECT * FROM sa_gods_11 WHERE uid NOT IN (SELECT from_uid FROM sa_pay_11)"
      sql(s"CREATE MATERIALIZED VIEW mv_sa_11 AS $viewBody")
      mvRefreshType("mv_sa_11") shouldBe RefreshTypeCode.GroupRecompute
      assertMvCorrect("mv_sa_11", viewBody)
      spark.table("mv_sa_11").count() shouldBe 2L

      // Inserting a NULL into the right poisons every comparison.
      sql("INSERT INTO sa_pay_11 VALUES (CAST(NULL AS INT), 0)")
      refreshMv("mv_sa_11")
      assertMvCorrect("mv_sa_11", viewBody)
      spark.table("mv_sa_11").count() shouldBe 0L
    }
  }
}
