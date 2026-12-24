package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Views that read source columns named with words DuckDB reserves, such as `Order`, `Group` or `Left`, back-quoted as
  * Spark requires. The compile text keeps them quoted, so each shape compiles for incremental maintenance under AUTO
  * and STRICT and refreshes incrementally and exactly.
  */
class ReservedWordColumnsCdfSpec extends IvmParitySpecBase("reserved-word-columns") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash     = "0123456789abcdef0123456789abcdef"
  private val Policies = Seq("a" -> "AUTO", "s" -> "INCREMENTAL STRICT")

  private def refresh(mv: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def create(mv: String, policy: String, query: String, ddl: String = "CREATE"): Unit = {
    sql(
      s"$ddl MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )
    val refreshType = MvCatalog.lookup(spark, TableIdentifier(mv)).get.refreshTypeName
    withClue(s"$mv: ")(refreshType should not be RefreshTypeCode.FullRefreshName)
  }

  private def exact(mv: String, query: String): Unit = withClue(s"$mv: ") {
    val view     = spark.table(mv)
    val expected = spark.sql(query)
    view.columns.toSeq shouldBe expected.columns.toSeq
    view.exceptAll(expected).count() shouldBe 0
    expected.exceptAll(view).count() shouldBe 0
  }

  /** Rows keyed by `id` whose `Order`, `Group` and `Left` columns carry reserved names, and labels per `Select`, with
    * an insert, an update and a delete per round.
    */
  private final class Sources(label: String) {
    val src = s"rwc_${label}_src"
    val dim = s"rwc_${label}_dim"
    sql(s"CREATE TABLE $src (id INT, `Order` STRING, `Group` INT, `Left` STRING, v INT) USING DELTA")
    sql(
      s"INSERT INTO $src VALUES (1, 'a', 1, 'x', 10), (2, 'b', 2, 'y', 20), (3, 'a', 1, 'y', 30), (4, 'b', 2, 'x', 40)"
    )
    sql(s"CREATE TABLE $dim (`Select` STRING, label STRING) USING DELTA")
    sql(s"INSERT INTO $dim VALUES ('a', 'A')")

    def change(n: Int): Unit = {
      sql(s"INSERT INTO $src VALUES (${10 + n}, '${if (n % 2 == 0) "a" else "c"}', $n, 'z', ${100 + n})")
      sql(s"UPDATE $src SET v = v + 1, `Group` = `Group` + 1 WHERE id = 3")
      sql(s"DELETE FROM $src WHERE id = ${Seq(4, 2, 11)(n - 1)}")
      sql(s"INSERT INTO $dim VALUES ('${if (n == 1) "b" else s"x$n"}', 'L$n')")
    }
  }

  /** AUTO and STRICT views of each query, created incremental and exact, then refreshed incrementally three times. */
  private def maintained(label: String, sources: Sources, queries: Seq[String]): Seq[(String, String, String)] = {
    val views = for {
      (query, q)       <- queries.zipWithIndex
      (suffix, policy) <- Policies
    } yield {
      val mv = s"rwc_${label}_${q}_$suffix"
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

  it("maintains projections and aggregates that read reserved-word columns") {
    val sources = new Sources("pa")
    maintained(
      "pa",
      sources,
      Seq(
        s"SELECT id, `Order`, `Left`, v FROM ${sources.src} WHERE v > 15",
        s"SELECT `Order`, COUNT(*) AS n, SUM(v) AS s FROM ${sources.src} GROUP BY `Order`",
        s"SELECT `order`, SUM(`Group`) AS total FROM ${sources.src} GROUP BY `order`"
      )
    )
  }

  it("maintains LEFT JOIN projections keyed on reserved-word columns") {
    val sources = new Sources("lj")
    maintained(
      "lj",
      sources,
      Seq(s"SELECT id, `Order`, label FROM ${sources.src} LEFT JOIN ${sources.dim} ON `Order` = `Select`")
    )
  }

  it("maintains windows partitioned by a reserved-word column") {
    val sources = new Sources("win")
    maintained(
      "win",
      sources,
      Seq(
        s"SELECT id, `Group`, ROW_NUMBER() OVER (PARTITION BY `Order` ORDER BY v, id, `Group`) AS rn FROM ${sources.src}"
      )
    )
  }

  it("replaces and re-creates such views incrementally") {
    val sources   = new Sources("ren")
    val views     = maintained("ren", sources, Seq(s"SELECT id, `Order`, v FROM ${sources.src} WHERE v > 15"))
    val replaced  = s"SELECT id, `Order`, `Left`, v FROM ${sources.src} WHERE v > 15"
    val recreated = s"SELECT `Group`, COUNT(*) AS n FROM ${sources.src} GROUP BY `Group`"
    views.foreach { case (mv, _, policy) =>
      create(mv, policy, replaced, "CREATE OR REPLACE")
      exact(mv, replaced)
      sql(s"DROP MATERIALIZED VIEW $mv")
      create(mv, policy, recreated)
      exact(mv, recreated)
    }
    sql(s"INSERT INTO ${sources.src} VALUES (20, 'a', 3, 'x', 200)")
    sql(s"DELETE FROM ${sources.src} WHERE id = 3")
    views.foreach { case (mv, _, _) =>
      withClue(mv)(refresh(mv) shouldBe "incremental_executed")
      exact(mv, recreated)
    }
  }
}
