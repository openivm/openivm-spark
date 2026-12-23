package org.openivm.spark.commands

import java.io.File

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Filtered projections without a backing table whose select lists spell their columns in another case than the
  * source declares them, or back-quote them. A refresh compares a view's own columns the way Spark resolves names, so
  * under AUTO and STRICT every refresh with retractions stays incremental and exact, and a FULL round trip rebuilds them
  * exactly.
  */
class ProjectionColumnSpellingCdfSpec extends IvmParitySpecBase("projection-column-spelling") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private def refresh(mv: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  /** A source declared with `id`, `group` and `value` columns, and AUTO and STRICT views of `select` over it, each
    * refreshed after an update, a delete and an insert, then through FULL and back.
    */
  private def spelled(label: String, id: String, group: String, value: String, select: String): Unit = {
    val src   = s"pcs_${label}_src"
    val query = s"$select FROM $src WHERE $value > 15"
    sql(s"CREATE TABLE $src ($id INT, $group STRING, $value INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30), (4, 'b', 40)")
    val views = Seq("a" -> "AUTO", "s" -> "INCREMENTAL STRICT").map { case (suffix, policy) =>
      val mv = s"pcs_${label}_$suffix"
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY $policy AS $query"
      )
      assertMvCorrect(mv, query)
      mv -> policy
    }
    def refreshed(n: Int): Unit = {
      sql(s"UPDATE $src SET $value = $value + 1 WHERE $id = 3")
      sql(s"DELETE FROM $src WHERE $id = ${Seq(4, 2, 11, 12, 13)(n - 1)}")
      sql(s"INSERT INTO $src VALUES (${10 + n}, 'b', ${100 + n})")
      views.foreach { case (mv, _) =>
        withClue(s"$mv refresh $n")(refresh(mv) shouldBe "incremental_executed")
        assertMvCorrect(mv, query)
      }
    }
    (1 to 3).foreach(refreshed)
    views.foreach { case (mv, policy) =>
      sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY FULL")
      assertMvCorrect(mv, query)
      sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY $policy")
      assertMvCorrect(mv, query)
    }
    (4 to 5).foreach(refreshed)
  }

  it("refreshes views that select upper-case source columns in lower case") {
    spelled("up", "ID", "GRP", "V", "SELECT id, grp, v")
  }

  it("refreshes views that select mixed-case source columns in another case") {
    spelled("mix", "Id", "gRp", "Val", "SELECT ID, GRP, val")
  }

  it("refreshes views that select back-quoted source columns") {
    spelled("bq", "`Order_Id`", "`Grp_Name`", "`V`", "SELECT `Order_Id`, `Grp_Name`, `V`")
  }
}
