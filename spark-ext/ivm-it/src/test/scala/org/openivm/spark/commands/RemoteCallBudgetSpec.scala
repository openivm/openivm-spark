package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** On OneLake each Delta log lookup and each plan that reads a table costs a remote call. A refresh with nothing to do
  * should make few of them, and at most a fixed number in each group of its steps. The view and its input live in a
  * schema a lakehouse keeps under an internal database, whose name a per-command cache must accept.
  */
class RemoteCallBudgetSpec extends IvmParitySpecBase("remote-call-budget") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    RemoteCallBudgetFixture.conf

  /** The steps before a refresh reads its inputs. */
  private val Admission = Set(
    "acquire_locks",
    "unpublished_refresh_adoption",
    "state_lag_check",
    "source_identity_check",
    "locked_definition_analysis",
    "upstream_publication_check"
  )

  it("makes a bounded number of lookups and plans at the start of a refresh with nothing to do") {
    FabricLakehouseCatalog.schema(spark, "rcb")
    sql("CREATE TABLE rcb.rcb_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO rcb.rcb_src VALUES (1, 10), (2, 20), (2, 5)")
    sql("CREATE MATERIALIZED VIEW rcb.rcb_mv AS SELECT k, sum(v) AS s FROM rcb.rcb_src GROUP BY k")
    sql("REFRESH MATERIALIZED VIEW rcb.rcb_mv")
    val (_, events)      = RemoteCallCounts.during(sql("REFRESH MATERIALIZED VIEW rcb.rcb_mv"))
    val steps            = RemoteCallCounts.bySteps(events, RefreshProfileCatalog.scanAll(spark), "rcb_mv")
    val (lookups, plans) = RemoteCallBudgetFixture.calls(steps, Admission)
    val threads          = events.groupBy(_.thread).map { case (t, es) => s"$t=${es.size}" }.mkString(", ")
    withClue(
      s"admission lookups=$lookups plans=$plans; by step ${steps.toSeq.sortBy(_._1).mkString(", ")}; " +
        s"all threads: $threads; "
    ) {
      lookups should be <= 8
      plans should be <= 5
    }
  }
}

class PublicationRemoteCallBudgetSpec extends IvmParitySpecBase("publication-remote-call-budget") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    RemoteCallBudgetFixture.conf

  it("bounds the post-query calls of an unchanged source-free publication") {
    val session = spark.newSession()
    val tables  = s"$warehouseDir/Tables"
    session.conf.set("spark.openivm.managedTablesRoot", tables)
    FabricLakehouseCatalog.schema(session, "rcbp", Some(tables))
    session
      .sql(
        "CREATE MATERIALIZED VIEW rcbp.rcbp_mv TBLPROPERTIES ('openivm.publish.table'='rcbp_public') " +
          "AS SELECT 1 AS k, 'constant' AS v"
      )
      .collect()
    session.sql("REFRESH MATERIALIZED VIEW rcbp.rcbp_mv").collect()
    val (_, events) = RemoteCallCounts.during(session.sql("REFRESH MATERIALIZED VIEW rcbp.rcbp_mv").collect())
    events should not be empty
    val rows = RefreshProfileCatalog.scanAll(session)
    rows.exists(r => r.viewName.endsWith("rcbp_mv") && r.stepName == "publish") shouldBe true
    val steps = RemoteCallCounts.bySteps(events, rows, "rcbp_mv")
    val afterQuery =
      Set("gc_prepare", "state_backup", "state_backup_enqueue", "gc_collect", "after_query_span", "(end)") ++
        steps.keySet.filter(_.startsWith("publish"))
    val (lookups, plans) = RemoteCallBudgetFixture.calls(steps, afterQuery)
    withClue(s"publication lookups=$lookups plans=$plans; by step ${steps.toSeq.sortBy(_._1).mkString(", ")}; ") {
      lookups should be > 0
      lookups should be <= 5
      plans should be <= 1
    }
    val actual   = session.table("rcbp.rcbp_public")
    val expected = session.sql("SELECT 1 AS k, 'constant' AS v")
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }
}

private object RemoteCallBudgetFixture {
  val conf: Map[String, String] =
    RemoteCallCounts.conf ++ Map(
      FeatureGate.ProfileRefreshKey        -> "true",
      FeatureGate.StateSyncAsyncEnabledKey -> "false"
    )

  def calls(steps: Map[String, (Int, Int)], group: Set[String]): (Int, Int) =
    steps.collect { case (step, counts) if group(step) => counts }.foldLeft((0, 0)) { case ((l, p), (a, b)) =>
      (l + a, p + b)
    }
}
