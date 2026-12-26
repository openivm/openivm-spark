package org.openivm.spark.parity

import org.openivm.spark.parity.base.IvmParitySpecBase

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.types.StringType
import org.openivm.spark.common.{MvCatalog, StagingCatalog}

/** Parity port of `openivm/test/sql/schema_evolution.test`.
  *
  * The openivm test exercises DuckDB-side ALTER TABLE semantics — ADD COLUMN,
  * DROP COLUMN, RENAME COLUMN — and asserts:
  *
  *   1. ALTERs on UN-referenced columns succeed; the delta table is synced;
  *      subsequent IVM refresh works.
  *   2. ALTERs on referenced columns are blocked with a clear error message.
  *   3. Sequences of ADD + DROP keep the MV correct after refresh.
  *
  * Spark 3.5's openivm extension follows the same policy (#297): every MV
  * records a `sourceSchemaFingerprint` (SHA-256 over the DDL of the source
  * columns its query reads) at CREATE time, and `RefreshMaterializedViewCommand`
  * recomputes it at refresh time. Under INCREMENTAL STRICT a change to a column
  * the MV reads raises an `AnalysisException` with the
  * `INCOMPATIBLE_VIEW_SCHEMA_CHANGE` error class, while AUTO rebuilds the MV
  * from the column as it is now; adding, dropping or changing a column it does
  * not read does neither.
  *
  * The user-facing recovery path is DROP + CREATE: drop the MV, alter the
  * base table, recreate the MV. This spec verifies:
  *
  *   - Adding or dropping an un-referenced column leaves the fingerprint, and
  *     incremental refresh, intact.
  *   - Fingerprint enforcement fires on a type change of a referenced column
  *     under INCREMENTAL STRICT, with the error class
  *     `INCOMPATIBLE_VIEW_SCHEMA_CHANGE`.
  *   - After DROP + ALTER + recreate the MV is fully functional with the
  *     new schema fingerprint.
  */
abstract class SchemaEvolutionScenarios extends IvmParitySpecBase("schema-evolution") {
  self: org.openivm.spark.parity.base.IvmParityMode =>

  protected def lookup(name: String) =
    MvCatalog.lookup(spark, TableIdentifier(name))

  /** Qualified table name as the DML interceptor sees it. */
  protected def qualName(tbl: String): String = {
    import org.apache.spark.sql.execution.datasources.LogicalRelation
    val a = sql(s"SELECT * FROM $tbl").queryExecution.analyzed
    a.collectFirst {
      case r: LogicalRelation if r.catalogTable.isDefined =>
        val id = r.catalogTable.get.identifier
        id.database.fold(id.table)(db => s"$db.${id.table}")
    }.getOrElse(tbl)
  }

  /** openivm-spark does NOT auto-prune staging rows on DROP MATERIALIZED VIEW
    * (a known limitation). When this spec drops the MV, alters the base table,
    * and recreates the MV under a new fingerprint, any leftover staging row
    * from BEFORE the drop will be re-applied by the next REFRESH and corrupt
    * bag-equality. This helper marks every staging row for `baseTable` as
    * consumed by the supplied fake MV name and prunes them.
    */
  protected def clearStaging(baseTable: String): Unit = {
    val orphans = StagingCatalog.collectFor(spark, "__schema_cleanup__", Seq(baseTable))
    if (orphans.nonEmpty) {
      StagingCatalog.markConsumed(spark, "__schema_cleanup__", orphans.map(_.stagingPath))
      StagingCatalog.pruneFullyConsumed(spark, Map(baseTable -> Seq("__schema_cleanup__")))
    }
  }

  /** Bidirectional EXCEPT ALL equivalence check. */
  protected def assertMvCorrect(mvName: String, expectedSql: String): Unit = {
    val expected = sql(expectedSql)
    val userCols = expected.columns.toSeq
    val mv       = spark.table(mvName).select(userCols.head, userCols.tail: _*)
    mv.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(mv).count() shouldBe 0L
  }

  // ──────────────────────────────────────────────────────────────────────────
  // (1) ADD COLUMN of a column the MV does not read keeps the fingerprint.
  // ──────────────────────────────────────────────────────────────────────────
  describe("(1) ADD COLUMN: an un-referenced column keeps the fingerprint → REFRESH maintains the MV") {

    it("refresh after ALTER TABLE … ADD COLUMNS maintains the MV") {
      sql("CREATE TABLE IF NOT EXISTS t_add(id INT, val INT, extra INT) USING DELTA")
      sql("INSERT INTO t_add VALUES (1,10,100),(2,20,200)")
      sql(
        "CREATE MATERIALIZED VIEW mv_add AS " +
          "SELECT val, SUM(val) AS total, COUNT(*) AS cnt FROM t_add GROUP BY val"
      )
      val originalFp = lookup("mv_add").get.sourceSchemaFingerprint

      sql("ALTER TABLE t_add ADD COLUMNS (bonus INT)")
      sql("INSERT INTO t_add VALUES (4, 30, 400, 50)")
      refreshMv("mv_add")

      lookup("mv_add").get.sourceSchemaFingerprint shouldBe originalFp
      assertMvCorrect(
        "mv_add",
        "SELECT val, SUM(val) AS total, COUNT(*) AS cnt FROM t_add GROUP BY val"
      )
    }
  }

  // ──────────────────────────────────────────────────────────────────────────
  // (2) DROP COLUMN of a column the MV does not read keeps the fingerprint.
  // ──────────────────────────────────────────────────────────────────────────
  describe("(2) DROP COLUMN: an un-referenced column keeps the fingerprint → REFRESH maintains the MV") {

    it("dropping a column not referenced by the MV leaves refresh intact") {
      sql("CREATE TABLE IF NOT EXISTS t_drop(id INT, val INT, extra INT) USING DELTA")
      sql("INSERT INTO t_drop VALUES (1,10,100),(2,20,200)")
      // Note: DROP COLUMN requires the Delta column-mapping property.
      sql(
        "ALTER TABLE t_drop SET TBLPROPERTIES (" +
          "'delta.minReaderVersion' = '2', " +
          "'delta.minWriterVersion' = '5', " +
          "'delta.columnMapping.mode' = 'name')"
      )
      sql(
        "CREATE MATERIALIZED VIEW mv_drop AS SELECT val, SUM(val) AS total FROM t_drop GROUP BY val"
      )

      // DROP the un-referenced `extra` column.
      sql("ALTER TABLE t_drop DROP COLUMN extra")
      sql("INSERT INTO t_drop VALUES (3, 30)")
      refreshMv("mv_drop")
      assertMvCorrect("mv_drop", "SELECT val, SUM(val) AS total FROM t_drop GROUP BY val")
    }
  }

  // ──────────────────────────────────────────────────────────────────────────
  // (3) A type change of a column the MV reads flips the fingerprint.
  // ──────────────────────────────────────────────────────────────────────────
  describe("(3) Column type change: fingerprint flips → STRICT REFRESH raises, AUTO rebuilds") {

    it("changing a referenced column's type via DROP+ADD trips the STRICT guard and rebuilds an AUTO view") {
      sql("CREATE TABLE IF NOT EXISTS t_type(id INT, val INT, extra INT) USING DELTA")
      sql("INSERT INTO t_type VALUES (1, 10, 100)")
      sql(
        "ALTER TABLE t_type SET TBLPROPERTIES (" +
          "'delta.minReaderVersion' = '2', " +
          "'delta.minWriterVersion' = '5', " +
          "'delta.columnMapping.mode' = 'name')"
      )
      sql(
        "CREATE MATERIALIZED VIEW mv_type REFRESH POLICY INCREMENTAL STRICT AS SELECT id, val FROM t_type"
      )
      sql("CREATE MATERIALIZED VIEW mv_type_auto AS SELECT id, val FROM t_type")
      val originalFp = lookup("mv_type").get.sourceSchemaFingerprint

      // Change `val`'s type by drop+add (Delta does not support
      // in-place type alteration). The fingerprint sees the new DDL.
      sql("ALTER TABLE t_type DROP COLUMN val")
      sql("ALTER TABLE t_type ADD COLUMNS (val STRING)")
      sql("INSERT INTO t_type VALUES (2, 200, 'hello')")

      val ex = the[Exception] thrownBy {
        refreshMv("mv_type")
      }
      causeChain(ex).map(_.getMessage).mkString("\n") should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
      // AUTO rebuilds the view from the column as it is now, as REFRESH ... FULL would.
      refreshMv("mv_type_auto")
      spark.table("mv_type_auto").schema("val").dataType shouldBe StringType
      assertMvCorrect("mv_type_auto", "SELECT id, val FROM t_type")

      sql("DROP MATERIALIZED VIEW mv_type")
      clearStaging(qualName("t_type"))
      sql("CREATE MATERIALIZED VIEW mv_type AS SELECT id, val FROM t_type")
      val newFp = lookup("mv_type").get.sourceSchemaFingerprint
      newFp should not be originalFp
      assertMvCorrect("mv_type", "SELECT id, val FROM t_type")
    }
  }

  // ──────────────────────────────────────────────────────────────────────────
  // (4) No-drift scenario: REFRESH succeeds when the fingerprint is stable.
  //     Mirrors the openivm "happy path" between schema-changing tests.
  // ──────────────────────────────────────────────────────────────────────────
  describe("(4) No schema drift — REFRESH succeeds and MV stays bag-equivalent") {

    it("a normal DML sequence with no ALTER between CREATE and REFRESH succeeds") {
      sql("CREATE TABLE IF NOT EXISTS t_stable(id INT, val INT) USING DELTA")
      sql("INSERT INTO t_stable VALUES (1,10),(2,20),(3,10)")
      sql(
        "CREATE MATERIALIZED VIEW mv_stable AS " +
          "SELECT val, SUM(val) AS total, COUNT(*) AS cnt FROM t_stable GROUP BY val"
      )

      // INSERT + DELETE + UPDATE batched.
      sql("INSERT INTO t_stable VALUES (4, 30), (5, 10)")
      sql("DELETE FROM t_stable WHERE id = 3")
      sql("UPDATE t_stable SET val = 99 WHERE id = 1")
      refreshMv("mv_stable")
      assertMvCorrect(
        "mv_stable",
        "SELECT val, SUM(val) AS total, COUNT(*) AS cnt FROM t_stable GROUP BY val"
      )
    }
  }

  // ──────────────────────────────────────────────────────────────────────────
  // (5) Multiple ADD + DROP cycles followed by DROP + CREATE.
  //     Mirrors openivm Test 6: many ALTER cycles, then verify the MV is
  //     still correct after the final recreate.
  // ──────────────────────────────────────────────────────────────────────────
  describe("(5) ADD + DROP cycles, then DROP + CREATE — MV is correct end to end") {

    it("after a cycle of ALTERs the recreated MV bag-equals the live base query") {
      sql("CREATE TABLE IF NOT EXISTS t_cycle(id INT, val INT, extra INT) USING DELTA")
      sql("INSERT INTO t_cycle VALUES (1,10,100),(2,20,200)")
      sql(
        "ALTER TABLE t_cycle SET TBLPROPERTIES (" +
          "'delta.minReaderVersion' = '2', " +
          "'delta.minWriterVersion' = '5', " +
          "'delta.columnMapping.mode' = 'name')"
      )
      sql(
        "CREATE MATERIALIZED VIEW mv_cycle AS " +
          "SELECT val, SUM(val) AS total, COUNT(*) AS cnt FROM t_cycle GROUP BY val"
      )

      // Cycle: ADD, ADD, DROP, DROP. After each ADD the next REFRESH would
      // fail; after the final DROP+CREATE everything must work again.
      sql("ALTER TABLE t_cycle ADD COLUMNS (temp1 INT)")
      sql("ALTER TABLE t_cycle ADD COLUMNS (temp2 STRING)")
      sql("INSERT INTO t_cycle VALUES (3, 10, 300, 1, 'hello')")
      // Recreate to consume the staging deltas under the new fingerprint.
      sql("DROP MATERIALIZED VIEW mv_cycle")
      clearStaging(qualName("t_cycle"))
      sql(
        "CREATE MATERIALIZED VIEW mv_cycle AS " +
          "SELECT val, SUM(val) AS total, COUNT(*) AS cnt FROM t_cycle GROUP BY val"
      )
      assertMvCorrect(
        "mv_cycle",
        "SELECT val, SUM(val) AS total, COUNT(*) AS cnt FROM t_cycle GROUP BY val"
      )

      // Now DROP both temp columns and again recreate.
      sql("ALTER TABLE t_cycle DROP COLUMN temp1")
      sql("ALTER TABLE t_cycle DROP COLUMN temp2")
      sql("INSERT INTO t_cycle VALUES (4, 20, 400)")
      sql("DROP MATERIALIZED VIEW mv_cycle")
      clearStaging(qualName("t_cycle"))
      sql(
        "CREATE MATERIALIZED VIEW mv_cycle AS " +
          "SELECT val, SUM(val) AS total, COUNT(*) AS cnt FROM t_cycle GROUP BY val"
      )
      assertMvCorrect(
        "mv_cycle",
        "SELECT val, SUM(val) AS total, COUNT(*) AS cnt FROM t_cycle GROUP BY val"
      )

      // A final batched DML on the steady schema must work via REFRESH.
      sql("INSERT INTO t_cycle VALUES (5, 10, 500), (6, 20, 600)")
      sql("DELETE FROM t_cycle WHERE id IN (2)")
      refreshMv("mv_cycle")
      assertMvCorrect(
        "mv_cycle",
        "SELECT val, SUM(val) AS total, COUNT(*) AS cnt FROM t_cycle GROUP BY val"
      )
    }
  }

  /** Returns the entire cause chain (including `t` itself). */
  protected def causeChain(t: Throwable): Seq[Throwable] = {
    val buf            = scala.collection.mutable.ArrayBuffer.empty[Throwable]
    var cur: Throwable = t
    while (cur != null) {
      buf += cur
      cur = cur.getCause
    }
    buf.toSeq
  }
}
