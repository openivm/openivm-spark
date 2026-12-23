package org.openivm.spark.commands

import java.io.File

import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A refresh refused with target_contract_changed names only recoveries that work (#330). RESTORE TABLE back to the
  * recorded version recovers a view whose own table gained a column. It cannot undo column mapping, which also raises
  * the table's protocol: Delta 3.2 refuses that RESTORE and Delta 4.2 keeps the protocol, so such a refusal names only
  * DROP MATERIALIZED VIEW and CREATE, which rebuild the view exactly.
  */
class OwnTableColumnMappingCdfSpec extends IvmParitySpecBase("own-table-column-mapping") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash     = "0123456789abcdef0123456789abcdef"
  private val policies = Seq("a" -> "", "s" -> "REFRESH POLICY INCREMENTAL STRICT")
  private val mapping =
    "SET TBLPROPERTIES ('delta.columnMapping.mode'='name','delta.minReaderVersion'='2','delta.minWriterVersion'='5')"
  private val triggers = Seq("map" -> mapping, "add" -> "ADD COLUMNS (c6x INT)")

  private def create(mv: String, policy: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') $policy " +
        s"AS $query"
    )

  private def refresh(mv: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def recorded(mv: String): Long =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.lastVersion

  private def ownTable(mv: String): String = s"delta.`${mvDataLocation(mv)}`"

  private def state(mv: String) =
    (mvDataVersion(mv), recorded(mv), spark.table(mv).collect().map(_.toString).sorted.toSeq)

  private def sources(p: String): Unit = {
    sql(s"CREATE TABLE ${p}_src (id INT, g STRING, v INT, owner STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_src VALUES (1, 'a', 10, 'x'), (2, 'b', 20, 'y'), (3, 'a', 30, 'x'), (4, 'b', 40, 'y')")
    sql(s"CREATE TABLE ${p}_lkp (id STRING, tag STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_lkp VALUES ('x', 'X'), ('y', 'Y')")
  }

  /** An update, a delete of the row the previous round inserted, an insert and a lookup change. */
  private def change(p: String, n: Int): Unit = {
    sql(s"UPDATE ${p}_src SET v = v + 1 WHERE id = ${n % 4 + 1}")
    sql(s"DELETE FROM ${p}_src WHERE id = ${9 + n}")
    sql(s"INSERT INTO ${p}_src VALUES (${10 + n}, '${"ab" (n % 2)}', ${100 + n}, '${"xy" (n % 2)}')")
    sql(s"UPDATE ${p}_lkp SET tag = 'T$n' WHERE id = '${"yx" (n % 2)}'")
  }

  /** AUTO and STRICT views of `query` whose own table gained column mapping, or a column, after a refresh. */
  private def recovers(p: String, query: String): Unit = {
    sources(p)
    val views = for {
      (trigger, alter) <- triggers
      (suffix, policy) <- policies
    } yield (s"${p}_${trigger}_$suffix", policy, alter)
    views.foreach { case (mv, policy, _) => create(mv, policy, query) }
    change(p, 0)
    views.foreach { case (mv, _, alter) =>
      withClue(mv)(refresh(mv) shouldBe "incremental_executed")
      assertMvCorrect(mv, query)
      spark.sql(s"ALTER TABLE ${ownTable(mv)} $alter").collect()
    }
    change(p, 1)
    views.foreach { case (mv, policy, alter) =>
      val restores = alter != mapping
      val version  = recorded(mv)
      val before   = state(mv)
      val error    = intercept[Exception](refresh(mv))
      withClue(s"$mv: ${error.getMessage}") {
        error shouldBe a[DeltaInputRefresh.UnprovenTarget]
        error.asInstanceOf[DeltaInputRefresh.UnprovenTarget].reason shouldBe "target_contract_changed"
        error.getMessage should include("DROP MATERIALIZED VIEW")
        if (restores) error.getMessage should include(s"RESTORE TABLE ${ownTable(mv)} TO VERSION AS OF $version")
        else error.getMessage should not include "RESTORE TABLE"
      }
      state(mv) shouldBe before
      if (restores) {
        spark.sql(s"RESTORE TABLE ${ownTable(mv)} TO VERSION AS OF $version").collect()
        withClue(mv)(refresh(mv) shouldBe "incremental_executed")
      } else {
        sql(s"DROP MATERIALIZED VIEW $mv")
        create(mv, policy, query)
      }
      withClue(mv) {
        assertMvCorrect(mv, query)
        spark.table(mv).columns should not contain "c6x"
      }
    }
    (2 to 3).foreach { n =>
      change(p, n)
      views.foreach { case (mv, _, _) =>
        withClue(mv)(refresh(mv) shouldBe "incremental_executed")
        assertMvCorrect(mv, query)
      }
    }
  }

  Seq(
    ("agg", "an aggregate", (p: String) => s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM ${p}_src GROUP BY g"),
    ("proj", "a filtered projection", (p: String) => s"SELECT id, g, v FROM ${p}_src WHERE v > 15"),
    (
      "ljp",
      "a left-join projection",
      (p: String) => s"SELECT d.id, d.g, d.v, l.tag FROM ${p}_src d LEFT JOIN ${p}_lkp l ON d.owner = l.id"
    ),
    (
      "max",
      "a MAX over a LEFT JOIN",
      (p: String) =>
        s"SELECT l.tag, MAX(d.v) AS mx FROM ${p}_src d LEFT JOIN ${p}_lkp l ON d.owner = l.id GROUP BY l.tag"
    ),
    ("cd", "a COUNT(DISTINCT)", (p: String) => s"SELECT g, COUNT(DISTINCT owner) AS n FROM ${p}_src GROUP BY g")
  ).foreach { case (label, shape, query) =>
    it(s"names only recoveries that work for $shape after column mapping or ADD COLUMNS on its own table") {
      recovers(s"ocm_$label", query(s"ocm_$label"))
    }
  }
}
