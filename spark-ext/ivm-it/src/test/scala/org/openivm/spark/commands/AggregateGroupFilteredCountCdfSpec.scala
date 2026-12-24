package org.openivm.spark.commands

import org.openivm.spark.common.{MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.Try

/** A FILTERed count beside min_by or max_by compiles to an AGGREGATE_GROUP program that recomputes the
  * affected groups. A group whose filtered count is 0 still has rows, so REFRESH must keep it.
  */
class AggregateGroupFilteredCountCdfSpec extends IvmParitySpecBase("aggregate-group-filtered-count") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map("spark.openivm.stateSync.async.enabled" -> "false")

  private val hash = "0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f"

  private val filtered = Seq(
    "minby"  -> "count(*) FILTER (WHERE a IS NULL) AS nulls, min_by(id, struct(b, id)) AS pick",
    "maxby"  -> "count(*) FILTER (WHERE a IS NULL) AS nulls, max_by(id, struct(b, id)) AS pick",
    "one"    -> "count(1) FILTER (WHERE a > 5) AS big, min_by(id, struct(b, id)) AS pick",
    "before" -> "count(*) FILTER (WHERE a IS NULL) AS nulls, count(*) AS n, min_by(id, struct(b, id)) AS pick"
  )

  private val controls = Seq(
    "first"   -> "count(*) AS n, count(*) FILTER (WHERE a IS NULL) AS nulls, min_by(id, b) AS pick",
    "casesum" -> "sum(CASE WHEN a IS NULL THEN 1 ELSE 0 END) AS nulls, min_by(id, b) AS pick"
  )

  private def body(table: String, aggregates: String): String = s"SELECT k, $aggregates FROM $table GROUP BY k"

  private def createSource(table: String): Unit = {
    sql(s"CREATE TABLE $table (id BIGINT, k INT, a INT, b INT) USING DELTA")
    sql(s"INSERT INTO $table VALUES (1, 1, NULL, 5), (2, 1, 7, 6), (3, 2, 8, 1), (4, 2, NULL, 2), (5, 3, 1, 1)")
  }

  private def create(view: String, table: String, aggregates: String, policy: String = ""): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash')" +
        s"$policy AS ${body(table, aggregates)}"
    )
    val id = spark.sessionState.sqlParser.parseTableIdentifier(view)
    MvCatalog.lookup(spark, id).map(_.refreshType) shouldBe Some(RefreshTypeCode.AggregateGroup)
  }

  private def refreshExactly(view: String, table: String, aggregates: String): Unit =
    withClue(s"$view: ") {
      val result = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      result.getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect(view, body(table, aggregates))
    }

  /** Creates every shape, AUTO and INCREMENTAL STRICT, over one source, changes it once and refreshes. */
  private def refreshAfter(prefix: String)(dml: String => String): Unit = {
    val table = s"${prefix}_t"
    createSource(table)
    val strict = " REFRESH POLICY INCREMENTAL STRICT"
    val views = filtered.flatMap { case (shape, aggregates) =>
      Seq((s"${prefix}_$shape", aggregates, ""), (s"${prefix}_${shape}_strict", aggregates, strict))
    } ++ controls.map { case (shape, aggregates) => (s"${prefix}_$shape", aggregates, "") }
    views.foreach { case (view, aggregates, policy) => create(view, table, aggregates, policy) }
    sql(dml(table))
    val inexact = views.flatMap { case (view, aggregates, _) =>
      Try(refreshExactly(view, table, aggregates)).failed.toOption.map(_.getMessage)
    }
    inexact shouldBe empty
  }

  it("takes a group's row count only from an unfiltered, non-DISTINCT COUNT of a non-null literal") {
    createSource("fcg_shape_t")
    def rowCount(aggregates: String): Option[String] =
      MvCommandHelper.extractCountStarAlias(spark.sql(body("fcg_shape_t", aggregates)).queryExecution.analyzed)
    rowCount("count(*) FILTER (WHERE a IS NULL) AS nulls, min_by(id, b) AS pick") shouldBe None
    rowCount("count(1) FILTER (WHERE a > 5) AS big") shouldBe None
    rowCount("count(DISTINCT 1) AS d") shouldBe None
    rowCount("count(NULL) AS z") shouldBe None
    rowCount("count(*) FILTER (WHERE a IS NULL) AS nulls, count(*) AS n") shouldBe Some("n")
    rowCount("count(1) AS n, count(*) FILTER (WHERE a IS NULL) AS nulls") shouldBe Some("n")
  }

  it("keeps every group after an UPDATE of one group") {
    refreshAfter("fcg_upd")(table => s"UPDATE $table SET a = 0 WHERE id = 1")
  }

  it("keeps every group after a DELETE from one group") {
    refreshAfter("fcg_del")(table => s"DELETE FROM $table WHERE id = 4")
  }

  it("keeps every group after a MERGE that updates one group and inserts another") {
    refreshAfter("fcg_mrg") { table =>
      s"MERGE INTO $table AS target USING (SELECT * FROM VALUES (4L, 2, 9, 2), (6L, 4, CAST(NULL AS INT), 3) " +
        "AS changes(id, k, a, b)) AS source ON target.id = source.id " +
        "WHEN MATCHED THEN UPDATE SET a = source.a WHEN NOT MATCHED THEN INSERT *"
    }
  }

  it("ignores a FILTERed count that an earlier version recorded as the view's row count") {
    val (table, view, aggregates) = ("fcg_old_t", "fcg_old_minby", filtered.head._2)
    createSource(table)
    create(view, table, aggregates)
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    MvCatalog.upsert(spark, meta.copy(properties = meta.properties + ("_ivm_count_col" -> "nulls")))
    sql(s"UPDATE $table SET a = 0 WHERE id = 1")
    refreshExactly(view, table, aggregates)
  }
}
