package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** In CDF mode INCREMENTAL STRICT keeps a count over materialized views joined to the DISTINCT rows of a lookup whose
  * membership its program can't count (#444) when a refresh keys a change to the groups it reaches: through the
  * count's one join, which a column it groups by binds through or whose inner join anchors it on one equality. CREATE,
  * EXPLAIN and ALTER refuse the other shapes (#542), whose every refresh after the lookup changed would refuse to
  * recompute. A Fabric lakehouse reports an input view under the schema's internal database, and `dbo` admits what
  * `default` admits (#536).
  */
class DeduplicatedLookupKeysCdfSpec extends IvmParitySpecBase("deduplicated-lookup-keys") with CdfMode {

  // The lakehouse's Tables folder, by URI, as Fabric gives it.
  private def tables = new File(warehouseDir, "Tables").toURI.toString.stripSuffix("/")

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.openivm.managedTablesRoot"    -> tables,
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString
  )

  // Schema `dbo` of a lakehouse, which refuses a direct lookup by its own name, as Fabric does.
  private lazy val lakehouse: Unit = {
    FabricLakehouseCatalog.schema(spark, "dbo", Some(tables))
    ()
  }

  private val hash = "0123456789abcdef0123456789abcdef"
  private val incremental =
    Set("incremental_executed", "no_pending_deltas", "noop_fast_exit", "cdf_net_zero_skip", "runtime_empty_delta_skip")

  private def create(view: String, query: String, policy: String = "INCREMENTAL STRICT"): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  // The catalog row of `view`, by the name it was published under.
  private def stored(view: String): MvMetadata =
    MvCatalog
      .lookupStored(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .getOrElse(fail(s"$view is missing"))

  Seq("dbo" -> "dkl", "default" -> "dkd").foreach { case (db, prefix) =>
    def named(name: String) = s"$db.${prefix}_$name"

    // Tables `<tag>_a (k, k2, v)`, `<tag>_b (k, k2, w)` and `<tag>_c (k, n)`, each read through a STRICT
    // materialized view.
    def inputs(tag: String): Seq[String] = {
      def table(name: String) = named(s"${tag}_$name")
      sql(s"CREATE TABLE ${table("a")} (k STRING, k2 INT, v STRING) USING DELTA")
      sql(s"CREATE TABLE ${table("b")} (k STRING, k2 INT, w INT) USING DELTA")
      sql(s"CREATE TABLE ${table("c")} (k STRING, n INT) USING DELTA")
      sql(s"INSERT INTO ${table("a")} VALUES ('a', 2, 'x'), ('b', 3, 'y'), ('c', 2, 'z'), ('d', 4, 'q')")
      sql(s"INSERT INTO ${table("b")} VALUES ('x', 2, 1), ('y', 2, 2), ('z', 3, 3), ('q', 4, 4)")
      sql(s"INSERT INTO ${table("c")} VALUES ('x', 2), ('y', 3), ('z', 4), ('w', 9)")
      Seq("a", "b", "c").map { name =>
        create(table(s"${name}_mv"), s"SELECT * FROM ${table(name)}")
        table(s"${name}_mv")
      }
    }

    it(s"keeps a count over a lookup that a refresh keys incremental, in `$db`") {
      if (db == "dbo") lakehouse
      val Seq(a, b, _) = inputs("k")
      val lookup       = s"(SELECT DISTINCT k2 AS s0 FROM (SELECT DISTINCT k, k2 FROM $b) d) s"
      val views = Seq(
        named("anchored") -> s"SELECT DISTINCT x.k FROM $a x JOIN $lookup ON x.k2 = s.s0",
        named("bound") -> (s"SELECT DISTINCT x.k2 FROM $a x JOIN (SELECT DISTINCT k AS s1, k2 AS s0 FROM " +
          s"(SELECT DISTINCT k, k2, w FROM $b) d) s ON x.k2 = s.s0 AND x.v = s.s1"),
        named("owned") -> s"SELECT DISTINCT s.s0 FROM $a x JOIN $lookup ON x.k2 = s.s0",
        named("defined") -> (s"WITH s AS (SELECT DISTINCT k2 AS s0 FROM (SELECT DISTINCT k, k2 FROM $b) d) " +
          s"SELECT DISTINCT x.k FROM $a x JOIN s ON x.k2 = s.s0")
      )
      views.foreach { case (view, query) =>
        create(view, query)
        stored(view).refreshTypeName shouldBe "AGGREGATE_GROUP"
        assertMvCorrect(view, query)
      }
      // ALTER admits the same count from AUTO, judging the program its refresh runs.
      val altered = named("altered") -> views.head._2
      create(altered._1, altered._2, "AUTO")
      sql(s"ALTER MATERIALIZED VIEW ${altered._1} SET REFRESH POLICY INCREMENTAL STRICT")
      stored(altered._1).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
      Seq(
        s"INSERT INTO ${named("k_b")} VALUES ('p', 4, 5), ('x', 3, 6)",
        s"DELETE FROM ${named("k_b")} WHERE k = 'y'",
        s"INSERT INTO ${named("k_a")} VALUES ('e', 3, 'p')",
        s"DELETE FROM ${named("k_b")} WHERE k2 = 2"
      ).foreach { change =>
        sql(change)
        Seq(a, b).foreach(refresh)
        (views :+ altered).foreach { case (view, query) =>
          withClue(s"$view after $change: ") {
            incremental should contain(refresh(view))
            assertMvCorrect(view, query)
          }
        }
      }
    }

    it(s"refuses at CREATE, EXPLAIN and ALTER a count over a lookup that a refresh can't key, in `$db`") {
      if (db == "dbo") lakehouse
      val Seq(a, b, c) = inputs("r")
      val lookup       = s"(SELECT DISTINCT k2 AS s0 FROM (SELECT DISTINCT k, k2 FROM $b) d) s"
      val refused = Seq(
        named("joined") -> (s"SELECT DISTINCT x.k FROM $a x JOIN (SELECT DISTINCT y.k2 AS s0 FROM $b y " +
          s"JOIN $c z ON y.k = z.k) s ON x.k2 = s.s0"),
        named("second") -> s"SELECT DISTINCT x.k FROM $a x JOIN $c z ON x.v = z.k JOIN $lookup ON x.k2 = s.s0",
        named("pairs") -> (s"SELECT DISTINCT x.k FROM $a x JOIN (SELECT DISTINCT k AS s1, k2 AS s0 FROM " +
          s"(SELECT DISTINCT k, k2, w FROM $b) d) s ON x.k2 = s.s0 AND x.v = s.s1"),
        named("filtered") ->
          s"SELECT DISTINCT x.k FROM $a x JOIN $lookup ON x.k2 = s.s0 WHERE x.v IN (SELECT k FROM $c)"
      )
      refused.foreach { case (view, query) =>
        withClue(s"$view: ") {
          val created = intercept[AnalysisException](create(view, query)).getMessage
          created should include("cannot use INCREMENTAL STRICT: OPERATOR_NOT_INCREMENTALIZABLE")
          created should include(MvCommandHelper.DeduplicatedLookupReason)
          spark.catalog.tableExists(view) shouldBe false
          sql(s"EXPLAIN CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
            .head()
            .getAs[String]("plan") should include(MvCommandHelper.DeduplicatedLookupReason)
        }
      }
      val (view, query) = refused.head
      create(view, query, "AUTO")
      val altered =
        intercept[AnalysisException](sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT"))
      altered.getMessage should include(MvCommandHelper.DeduplicatedLookupReason)
      stored(view).refreshPolicy shouldBe RefreshPolicy.Auto
      // AUTO recomputes the view after its lookup changed.
      sql(s"DELETE FROM ${named("r_c")} WHERE k = 'x'")
      refresh(c)
      refresh(view) shouldBe "full_refresh_executed"
      assertMvCorrect(view, query)
    }
  }
}
