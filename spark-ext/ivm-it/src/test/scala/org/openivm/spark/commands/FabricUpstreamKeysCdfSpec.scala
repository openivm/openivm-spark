package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.Row
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A Fabric lakehouse reports every relation of schema `dbo` under an internal database, while a materialized view's
  * catalog row keeps the schema it was published in. INCREMENTAL STRICT reads the keys an upstream view proves or
  * declares from that row, and names the views to key by it, in a lakehouse as in the default database.
  */
class FabricUpstreamKeysCdfSpec extends IvmParitySpecBase("fabric-upstream-keys") with CdfMode {

  // The lakehouse's Tables folder, by URI, as Fabric gives it.
  private def tables = new File(warehouseDir, "Tables").toURI.toString.stripSuffix("/")

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.openivm.managedTablesRoot"    -> tables
  )

  // Schema `dbo` of a lakehouse, which refuses a direct lookup by its own name, as Fabric does.
  private lazy val lakehouse: Unit = {
    FabricLakehouseCatalog.schema(spark, "dbo", Some(tables))
    ()
  }

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, query: String, key: Option[String] = None): Unit = {
    val declared = key.fold("")(k => s", 'openivm.contract.uniqueKey'='$k'")
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash'$declared) " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
  }

  private def explain(view: String, query: String): Row =
    sql(s"EXPLAIN CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").head()

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  // After each change the upstream views refresh, then the view refreshes incrementally and matches its query.
  private def maintains(view: String, query: String, upstream: Seq[String], changes: Seq[String]): Unit =
    changes.foreach { change =>
      sql(change)
      upstream.foreach(refreshMv)
      withClue(s"$view after $change: ") {
        refresh(view).getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }

  // Each key's latest event, numbered over all rows by its key and joined to a dimension on it. STRICT accepts the
  // ROW_NUMBER beside the partitioned window only while the dimension's key keeps the fact's key unique.
  private def numbered(p: String, dim: String => String, key: Option[String]): Unit = {
    sql(s"CREATE TABLE ${p}_events (k STRING, v INT) USING DELTA")
    sql(s"CREATE TABLE ${p}_names (k STRING, n STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_events VALUES ('a', 1), ('a', 2), ('b', 3)")
    sql(s"INSERT INTO ${p}_names VALUES ('a', 'x'), ('b', 'y')")
    create(s"${p}_dim", dim(s"${p}_names"), key)
    val fact =
      s"""SELECT CAST(ROW_NUMBER() OVER (ORDER BY f.k, STRUCT(*)) AS INT) AS fact_key, f.k, f.v, d.n
         |FROM (
         |  SELECT k, v FROM (
         |    SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC, STRUCT(*)) AS rn FROM ${p}_events
         |  ) WHERE rn = 1
         |) f
         |LEFT JOIN ${p}_dim d ON f.k = d.k""".stripMargin
    explain(s"${p}_fact", fact).getAs[String]("explain") should include("\"eligible\":true")
    create(s"${p}_fact", fact)
    assertMvCorrect(s"${p}_fact", fact)
    maintains(
      s"${p}_fact",
      fact,
      Seq(s"${p}_dim"),
      Seq(
        s"INSERT INTO ${p}_events VALUES ('c', 4), ('a', 5)",
        s"INSERT INTO ${p}_names VALUES ('c', 'z')",
        s"UPDATE ${p}_events SET v = 0 WHERE k = 'b'",
        s"DELETE FROM ${p}_events WHERE k = 'a' AND v = 5"
      )
    )
  }

  // Each case runs in the lakehouse schema and, as its control, in the default database.
  Seq("dbo" -> "fuk", "default" -> "fud").foreach { case (db, prefix) =>
    val p = s"$db.$prefix"

    it(s"carries a key an upstream view proves into a reader in `$db`") {
      if (db == "dbo") lakehouse
      numbered(s"${p}_p", names => s"SELECT k, MAX(n) AS n FROM $names GROUP BY k", None)
    }

    it(s"carries a key an upstream view declares into a reader in `$db`") {
      if (db == "dbo") lakehouse
      numbered(s"${p}_d", names => s"SELECT k, n FROM $names", Some("""["k"]"""))
    }

    it(s"names a joined view to key by its published name, then relies on the key it declares, in `$db`") {
      if (db == "dbo") lakehouse
      sql(s"CREATE TABLE ${p}_raw (rid INT, aid INT, code STRING) USING DELTA")
      sql(s"CREATE TABLE ${p}_code_raw (code STRING) USING DELTA")
      sql(s"INSERT INTO ${p}_raw VALUES (1, 1, 'e1'), (1, 2, NULL), (2, 1, 'e2')")
      sql(s"INSERT INTO ${p}_code_raw VALUES ('e1'), ('e2')")
      create(s"${p}_facts", s"SELECT rid, aid, MAX(code) AS code FROM ${p}_raw GROUP BY rid, aid")
      val codes =
        s"SELECT CAST(ROW_NUMBER() OVER (ORDER BY code, STRUCT(*)) AS INT) AS code_key, code FROM ${p}_code_raw"
      create(s"${p}_codes", codes)
      val fact =
        s"""SELECT CAST(ROW_NUMBER() OVER (ORDER BY f.rid, f.aid) AS INT) AS fact_key, f.rid, f.aid,
           |  COALESCE(c.code_key, -1) AS code_key
           |FROM ${p}_facts f LEFT JOIN ${p}_codes c ON f.code = c.code""".stripMargin
      TieOrder.findings(spark, sql(fact).queryExecution.analyzed).map(_.message).mkString should include(
        s"""'openivm.contract.uniqueKey'='["code"]' on `$db`.`${prefix}_codes`"""
      )
      // Without that key a repeated code ties its rows, which the order that EXPLAIN reports numbers.
      explain(s"${p}_tied", fact).getAs[String]("plan") should include(
        "Completed window ORDER BY with: STRUCT(`rid`, `aid`, `f`.`code`, `code_key`, `c`.`code`)"
      )
      create(s"${p}_tied", fact)
      maintains(
        s"${p}_tied",
        fact.replace("f.rid, f.aid)", "f.rid, f.aid, STRUCT(f.rid, f.aid, f.code, c.code_key, c.code))"),
        Seq(s"${p}_facts", s"${p}_codes"),
        Seq(
          s"INSERT INTO ${p}_code_raw VALUES ('e1')",
          s"DELETE FROM ${p}_code_raw WHERE code = 'e1'",
          s"INSERT INTO ${p}_code_raw VALUES ('e1')"
        )
      )
      create(s"IF NOT EXISTS ${p}_codes", codes, Some("""["code"]"""))
      create(s"${p}_fact", fact)
      assertMvCorrect(s"${p}_fact", fact)
      maintains(
        s"${p}_fact",
        fact,
        Seq(s"${p}_facts", s"${p}_codes"),
        Seq(
          s"INSERT INTO ${p}_raw VALUES (3, 1, 'e3')",
          s"INSERT INTO ${p}_code_raw VALUES ('e3')",
          s"DELETE FROM ${p}_raw WHERE rid = 1 AND aid = 2"
        )
      )
    }
  }
}
