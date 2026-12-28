package org.openivm.spark.commands

import java.io.File

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Output columns whose names are not plain identifiers, such as `Order-Id`, `Order Id` or `Order.Id`, whether a view
  * aliases a column to one or reads a source column so named. The compiled program and backing table use physical
  * names and the public view restores the user's, so each shape creates under AUTO and STRICT, keeps the names and
  * refreshes incrementally and exactly.
  */
class NonIdentifierOutputNamesCdfSpec extends IvmParitySpecBase("non-identifier-output-names") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash     = "0123456789abcdef0123456789abcdef"
  private val Policies = Seq("a" -> "AUTO", "s" -> "INCREMENTAL STRICT")

  private def refresh(mv: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def create(mv: String, policy: String, query: String, ddl: String = "CREATE"): Unit =
    sql(
      s"$ddl MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  /** The view has the definition's column names and, both ways, its rows. Columns are compared by position: a name
    * with a dot cannot be selected by name.
    */
  private def exact(mv: String, query: String): Unit = withClue(s"$mv: ") {
    val view     = spark.table(mv)
    val expected = spark.sql(query)
    view.columns.toSeq shouldBe expected.columns.toSeq
    view.exceptAll(expected).count() shouldBe 0
    expected.exceptAll(view).count() shouldBe 0
  }

  /** `id`, `g`, `v` rows and their `g` labels, with an insert, an update and a delete per round. */
  private final class Sources(label: String, idColumn: String = "id") {
    val src = s"nio_${label}_src"
    val dim = s"nio_${label}_dim"
    sql(s"CREATE TABLE $src ($idColumn INT, g STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30), (4, 'b', 40)")
    sql(s"CREATE TABLE $dim (g STRING, label STRING) USING DELTA")
    sql(s"INSERT INTO $dim VALUES ('a', 'A')")

    def change(n: Int): Unit = {
      sql(s"INSERT INTO $src VALUES (${10 + n}, '${if (n % 2 == 0) "a" else "c"}', ${100 + n})")
      sql(s"UPDATE $src SET v = v + 1 WHERE $idColumn = 3")
      sql(s"DELETE FROM $src WHERE $idColumn = ${Seq(4, 2, 11)(n - 1)}")
      sql(s"INSERT INTO $dim VALUES ('${if (n == 1) "b" else s"x$n"}', 'L$n')")
    }
  }

  /** AUTO and STRICT views of each query over `sources`, created exact and refreshed incrementally three times. */
  private def maintained(label: String, sources: Sources, queries: Seq[String]): Seq[(String, String, String)] = {
    val views = for {
      (query, q)       <- queries.zipWithIndex
      (suffix, policy) <- Policies
    } yield {
      val mv = s"nio_${label}_${q}_$suffix"
      create(mv, policy, query)
      exact(mv, query)
      (mv, query, policy)
    }
    (1 to 3).foreach { n =>
      sources.change(n)
      views.foreach { case (mv, query, _) =>
        withClue(s"$mv refresh $n: ")(refresh(mv) shouldBe "incremental_executed")
        exact(mv, query)
      }
    }
    views
  }

  it("maintains projections that alias columns to names with a hyphen, a space and a dot") {
    val sources = new Sources("proj")
    maintained(
      "proj",
      sources,
      Seq(s"SELECT id AS `Order-Id`, g AS `Group Name`, v AS `v.value` FROM ${sources.src} WHERE v > 15")
    )
  }

  it("maintains aggregates grouped by a column or by an alias whose name is not an identifier") {
    val sources = new Sources("agg")
    maintained(
      "agg",
      sources,
      Seq(
        s"SELECT g AS `Group-Key`, COUNT(*) AS `Row Count`, SUM(v) AS `Total.V` FROM ${sources.src} GROUP BY g",
        s"SELECT g AS `group key`, SUM(v) AS `order-total` FROM ${sources.src} GROUP BY `group key`"
      )
    )
  }

  it("maintains LEFT JOIN projections whose outputs are not identifiers") {
    val sources = new Sources("lj")
    maintained(
      "lj",
      sources,
      Seq(
        s"SELECT s.id AS `Order-Id`, s.v AS `Amount.Value`, d.label AS `Label Text` FROM ${sources.src} s " +
          s"LEFT JOIN ${sources.dim} d ON s.g = d.g"
      )
    )
  }

  it("maintains windows whose outputs are not identifiers") {
    val sources = new Sources("win")
    maintained(
      "win",
      sources,
      Seq(
        s"SELECT id AS `Order-Id`, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v, id) AS `Row.Number` FROM ${sources.src}"
      )
    )
  }

  it("maintains views that read a source column named with a hyphen as written") {
    val sources = new Sources("src", "`Order-Id`")
    maintained(
      "src",
      sources,
      Seq(
        s"SELECT `Order-Id`, g, v FROM ${sources.src} WHERE v > 15",
        s"SELECT g, COUNT(`Order-Id`) AS n, MAX(`Order-Id`) AS `Max-Id` FROM ${sources.src} GROUP BY g"
      )
    )
  }

  it("renames, rebuilds and re-creates such views exactly") {
    val sources = new Sources("ren")
    val views   = maintained("ren", sources, Seq(s"SELECT id AS `Order-Id`, v FROM ${sources.src} WHERE v > 15"))
    views.foreach { case (mv, _, policy) =>
      val renamed = s"SELECT id AS `Order Id`, v AS `v.amount` FROM ${sources.src} WHERE v > 15"
      create(mv, policy, renamed, "CREATE OR REPLACE")
      exact(mv, renamed)
      sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY FULL")
      exact(mv, renamed)
      sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY $policy")
      exact(mv, renamed)
      sql(s"DROP MATERIALIZED VIEW $mv")
      val plain = s"SELECT id AS `Order_Id`, v FROM ${sources.src} WHERE v > 15"
      create(mv, policy, plain)
      exact(mv, plain)
    }
    sql(s"INSERT INTO ${sources.src} VALUES (20, 'a', 200)")
    sql(s"DELETE FROM ${sources.src} WHERE id = 3")
    views.foreach { case (mv, _, _) =>
      withClue(mv)(refresh(mv) shouldBe "incremental_executed")
      exact(mv, s"SELECT id AS `Order_Id`, v FROM ${sources.src} WHERE v > 15")
    }
  }
}
