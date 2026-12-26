package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** A view over another materialized view that a lakehouse reports under its internal database name switches its
  * refresh policy (#376). The policy baseline binds the upstream view through the catalog entry both names resolve
  * to, so the switch, a repeat of it, INCREMENTAL STRICT and dbt's same-SQL CREATE OR REPLACE all succeed. Every view
  * is compared with its query after every refresh.
  */
abstract class PolicySwitchFabricNamesScenarios extends IvmParitySpecBase("policy-switch-fabric-names") {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.extensions" -> Seq(
      "io.delta.sql.DeltaSparkSessionExtension",
      "org.openivm.spark.OpenIvmSparkExtensions",
      classOf[FabricNameEncodingExtension].getName
    ).mkString(","),
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val parentHash = "0123456789abcdef0123456789abcdef"
  private val readerHash = "fedcba9876543210fedcba9876543210"

  private def guarded(view: String, hash: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def policy(db: String, view: String): RefreshPolicy =
    MvCatalog.lookupStored(spark, TableIdentifier(view, Some(db))).get.refreshPolicy

  /** Runs `body` while the lakehouse reports `db` under its internal name and resolves that name as `db`. */
  private def reporting[A](db: String)(body: => A): A = {
    val keys = Seq(FabricNameEncoding.DatabaseKey, FabricNameEncoding.ReportedKey, FabricNameEncoding.ResolveKey)
    keys.zip(Seq(db, s"__fabric_encoded__${db}_7d1f", "true")).foreach { case (k, v) => spark.conf.set(k, v) }
    try body
    finally keys.foreach(spark.conf.unset)
  }

  it("switches a view over an upstream view reported under an internal database name out of REFRESH POLICY FULL") {
    val db     = s"psf_${modeLabel}"
    val parent = s"spark_catalog.$db.p"
    val reader = s"spark_catalog.$db.dn"
    val query  = s"SELECT k, SUM(v) AS s, COUNT(*) AS n FROM $db.src WHERE v > 0 GROUP BY k"
    val reads  = s"SELECT * FROM ($query)"
    def changed(id: Int): Unit = {
      sql(s"INSERT INTO spark_catalog.$db.src VALUES ($id, 'b', 7), (${id + 1}, 'd', 40)")
      sql(s"UPDATE spark_catalog.$db.src SET v = v + 1 WHERE id = 2")
      sql(s"DELETE FROM spark_catalog.$db.src WHERE id = $id")
      guarded(parent, parentHash) shouldBe "incremental_executed"
      assertMvCorrect(parent, query)
    }
    def readerRefresh(expected: String): Unit = {
      guarded(reader, readerHash) shouldBe expected
      assertMvCorrect(reader, reads)
    }
    sql(s"CREATE DATABASE $db")
    reporting(db) {
      sql(s"CREATE TABLE spark_catalog.$db.src (id INT, k STRING, v INT) USING DELTA")
      sql(s"INSERT INTO spark_catalog.$db.src VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 30), (4, 'c', 5)")
      sql(
        s"CREATE MATERIALIZED VIEW $parent TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$parentHash') " +
          s"REFRESH POLICY AUTO AS $query"
      )
      val definition = s"$reader TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$readerHash')"
      sql(s"CREATE MATERIALIZED VIEW $definition REFRESH POLICY FULL AS SELECT * FROM $parent")
      // The reader records the upstream view under the database name the lakehouse reports.
      MvCatalog
        .lookupStored(spark, TableIdentifier("dn", Some(db)))
        .get
        .sourceTables
        .exists(_.endsWith(s"__fabric_encoded__${db}_7d1f.p")) shouldBe true
      changed(11)
      readerRefresh("full_refresh_executed")

      sql(s"ALTER MATERIALIZED VIEW $reader SET REFRESH POLICY AUTO")
      policy(db, "dn") shouldBe RefreshPolicy.Auto
      // A repeat of the switch keeps the view as it is.
      sql(s"ALTER MATERIALIZED VIEW $reader SET REFRESH POLICY AUTO")
      changed(21)
      readerRefresh("incremental_executed")

      sql(s"ALTER MATERIALIZED VIEW $reader SET REFRESH POLICY FULL")
      changed(31)
      readerRefresh("full_refresh_executed")
      sql(s"ALTER MATERIALIZED VIEW $reader SET REFRESH POLICY INCREMENTAL STRICT")
      policy(db, "dn") shouldBe RefreshPolicy.IncrementalStrict
      changed(41)
      readerRefresh("incremental_executed")

      // dbt replaces a view whose SQL is unchanged by switching its policy.
      sql(s"ALTER MATERIALIZED VIEW $reader SET REFRESH POLICY FULL")
      sql(s"CREATE OR REPLACE MATERIALIZED VIEW $definition REFRESH POLICY AUTO AS SELECT * FROM $parent")
      policy(db, "dn") shouldBe RefreshPolicy.Auto
      changed(51)
      readerRefresh("incremental_executed")
    }
  }
}

class PolicySwitchFabricNamesSpec    extends PolicySwitchFabricNamesScenarios with InterceptMode
class PolicySwitchFabricNamesCdfSpec extends PolicySwitchFabricNamesScenarios with CdfMode
