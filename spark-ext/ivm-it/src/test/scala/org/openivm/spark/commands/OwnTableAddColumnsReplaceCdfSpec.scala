package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A same-SQL CREATE OR REPLACE MATERIALIZED VIEW after ALTER TABLE ... ADD COLUMNS on the view's own Delta table
  * (#330). No refresh writes that table again, so the replacement rebuilds the view exactly at fresh paths under AUTO
  * and INCREMENTAL STRICT, and later refreshes stay incremental. A view another view reads cannot be replaced, so it
  * refuses before writing and names the DROP that rebuilds it with its readers. A view whose own table kept its
  * columns is restated in place.
  */
class OwnTableAddColumnsReplaceCdfSpec extends IvmParitySpecBase("own-table-add-columns-replace") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash     = "0123456789abcdef0123456789abcdef"
  private val policies = Seq("a" -> "", "s" -> "REFRESH POLICY INCREMENTAL STRICT")

  private def create(mv: String, policy: String, query: String, replace: Boolean = false): Unit =
    sql(
      s"CREATE ${if (replace) "OR REPLACE " else ""}MATERIALIZED VIEW $mv " +
        s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') $policy AS $query"
    )

  private def refresh(mv: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def meta(mv: String): MvMetadata =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get

  private def ownTable(mv: String): String = s"delta.`${mvDataLocation(mv)}`"

  private def rows(mv: String): Seq[String] = spark.table(mv).collect().map(_.toString).sorted.toSeq

  private def sources(p: String): Unit = {
    sql(s"CREATE TABLE ${p}_src (id INT, g STRING, v INT, owner STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_src VALUES (1, 'a', 10, 'x'), (2, 'b', 20, 'y'), (3, 'a', 30, 'x'), (4, 'b', 40, 'y')")
    sql(s"CREATE TABLE ${p}_lkp (id STRING, tag STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_lkp VALUES ('x', 'X'), ('y', 'Y')")
  }

  /** One round of changes per refresh: an insert; an update, a delete and an insert; a changed lookup and a NULL key;
    * deletes on both sides and an update; inserts on both sides.
    */
  private def rounds(p: String): Seq[Seq[String]] = Seq(
    Seq(s"INSERT INTO ${p}_src VALUES (5, 'a', 50, 'y')"),
    Seq(
      s"UPDATE ${p}_src SET v = v + 1 WHERE id = 2",
      s"DELETE FROM ${p}_src WHERE id = 3",
      s"INSERT INTO ${p}_src VALUES (6, 'b', 60, 'x')"
    ),
    Seq(s"UPDATE ${p}_lkp SET tag = 'Y2' WHERE id = 'y'", s"INSERT INTO ${p}_src VALUES (7, 'c', 70, NULL)"),
    Seq(
      s"DELETE FROM ${p}_src WHERE id = 7",
      s"DELETE FROM ${p}_lkp WHERE id = 'x'",
      s"UPDATE ${p}_src SET v = v + 1 WHERE id = 1"
    ),
    Seq(s"INSERT INTO ${p}_lkp VALUES ('x', 'X3')", s"INSERT INTO ${p}_src VALUES (8, 'a', 80, 'x')")
  )

  private def addColumn(mv: String): Unit = spark.sql(s"ALTER TABLE ${ownTable(mv)} ADD COLUMNS (c6x INT)").collect()

  /** AUTO and STRICT views of `query`: refreshed incrementally, then given a column on their own table and restated
    * with the same statement after their sources changed. Each is rebuilt exactly, and three refreshes over inserts,
    * updates and deletes stay incremental and exact.
    */
  private def rebuilds(p: String, query: String): Unit = {
    sources(p)
    val views = policies.map { case (suffix, policy) => s"${p}_$suffix" -> policy }
    views.foreach { case (mv, policy) => create(mv, policy, query) }
    rounds(p).head.foreach(sql)
    views.foreach { case (mv, _) =>
      withClue(mv)(refresh(mv) shouldBe "incremental_executed")
      assertMvCorrect(mv, query)
      addColumn(mv)
    }
    rounds(p)(1).foreach(sql)
    views.foreach { case (mv, policy) =>
      val before = meta(mv)
      create(mv, policy, query, replace = true)
      withClue(mv) {
        spark.read.format("delta").load(mvDataLocation(mv)).columns should not contain "c6x"
        meta(mv).location should not be before.location
        meta(mv).refreshTypeName shouldBe before.refreshTypeName
        assertMvCorrect(mv, query)
      }
    }
    rounds(p).drop(2).foreach { statements =>
      statements.foreach(sql)
      views.foreach { case (mv, _) =>
        withClue(mv)(Seq("incremental_executed", "no_pending_deltas", "cdf_net_zero_skip") should contain(refresh(mv)))
        assertMvCorrect(mv, query)
      }
    }
  }

  Seq(
    ("agg", "an aggregate", (p: String) => s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM ${p}_src GROUP BY g"),
    (
      "ljp",
      "a left-join projection",
      (p: String) => s"SELECT d.id, d.g, d.v, l.tag FROM ${p}_src d LEFT JOIN ${p}_lkp l ON d.owner = l.id"
    ),
    ("hav", "a HAVING aggregate", (p: String) => s"SELECT g, SUM(v) AS s FROM ${p}_src GROUP BY g HAVING SUM(v) > 40"),
    (
      "max",
      "a MAX over a LEFT JOIN",
      (p: String) =>
        s"SELECT l.tag, MAX(d.v) AS mx FROM ${p}_src d LEFT JOIN ${p}_lkp l ON d.owner = l.id GROUP BY l.tag"
    ),
    ("cd", "a COUNT(DISTINCT)", (p: String) => s"SELECT g, COUNT(DISTINCT owner) AS n FROM ${p}_src GROUP BY g")
  ).foreach { case (label, shape, query) =>
    it(s"rebuilds $shape exactly on a same-SQL CREATE OR REPLACE after ADD COLUMNS on its own table") {
      rebuilds(s"oar_$label", query(s"oar_$label"))
    }
  }

  it("refuses a same-SQL CREATE OR REPLACE of a view another view reads, naming the DROP that rebuilds both") {
    val p     = "oar_up"
    val query = s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM ${p}_src GROUP BY g"
    val up    = s"${p}_a"
    val down  = s"${p}_child"
    val child = s"SELECT g, s FROM $up WHERE n > 1"
    sources(p)
    create(up, "", query)
    create(down, "", child)
    rounds(p).head.foreach(sql)
    Seq(up -> query, down -> child).foreach { case (mv, q) =>
      withClue(mv)(refresh(mv) shouldBe "incremental_executed")
      assertMvCorrect(mv, q)
    }
    addColumn(up)
    rounds(p)(1).foreach(sql)
    val before = (meta(up), mvDataVersion(up), rows(up))
    val error  = intercept[AnalysisException](create(up, "", query, replace = true))
    withClue(error.getMessage) {
      error.getMessage should include("other materialized views or streaming tables read it")
      error.getMessage should include(s"DROP MATERIALIZED VIEW `$up` CASCADE, which also drops the views")
      error.getMessage should not include "RESTORE TABLE"
      error.getMessage should include("The existing view is unchanged")
    }
    (meta(up), mvDataVersion(up), rows(up)) shouldBe before
    sql(s"DROP MATERIALIZED VIEW $up CASCADE")
    create(up, "", query)
    create(down, "", child)
    rounds(p)(2).foreach(sql)
    Seq(up -> query, down -> child).foreach { case (mv, q) =>
      withClue(mv)(refresh(mv) shouldBe "incremental_executed")
      assertMvCorrect(mv, q)
    }
  }

  it("restates a view in place when its own table kept its columns, after a column comment too") {
    val p     = "oar_keep"
    val query = s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM ${p}_src GROUP BY g"
    sources(p)
    val views = policies.map { case (suffix, policy) => s"${p}_$suffix" -> policy }
    views.foreach { case (mv, policy) => create(mv, policy, query) }
    rounds(p).head.foreach(sql)
    views.foreach { case (mv, policy) =>
      refresh(mv)
      def restated(): Unit = {
        val before  = meta(mv)
        val version = mvDataVersion(mv)
        create(mv, policy, query, replace = true)
        val after = meta(mv)
        after.location shouldBe before.location
        after.properties(MvMetadata.TargetDeltaTableIdKey) shouldBe before.properties(MvMetadata.TargetDeltaTableIdKey)
        after.changeWatermarks shouldBe before.changeWatermarks
        after.refreshPolicy shouldBe before.refreshPolicy
        mvDataVersion(mv) shouldBe version
        assertMvCorrect(mv, query)
      }
      withClue(mv) {
        restated()
        // dbt's persist_docs comments a column of the view's own table, which keeps its columns.
        spark.sql(s"ALTER TABLE ${ownTable(mv)} CHANGE COLUMN g COMMENT 'documented by persist_docs'").collect()
        mvDataVersion(mv) should be > meta(mv).lastVersion
        restated()
      }
    }
    rounds(p)(1).foreach(sql)
    views.foreach { case (mv, _) =>
      withClue(mv)(refresh(mv) shouldBe "incremental_executed")
      assertMvCorrect(mv, query)
    }
  }
}
