package org.openivm.spark.commands

import java.io.{File, FileWriter}

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class TraceCallsSpec extends IvmParitySpecBase("trace-calls") with CdfMode {
  private def tables = new File(warehouseDir, "Tables").toURI.toString.stripSuffix("/")
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.openivm.profile.refresh"      -> "true",
    "spark.openivm.managedTablesRoot"    -> tables,
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString
  ) ++ RemoteCallCounts.conf

  private def traced(label: String)(body: => Unit): Unit = {
    val (_, calls) = RemoteCallCounts.during(body)
    val w          = new FileWriter("/tmp/calls.tsv", true)
    calls.foreach(c => w.write(s"$label\t${c.kind}\t${c.thread}\n"))
    w.close()
  }

  it("traces") {
    val db = "dbo"
    FabricLakehouseCatalog.schema(spark, db, Some(tables))
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE TABLE $db.fact USING DELTA AS SELECT id, id % 5 AS k, current_date() - CAST(id % 9 AS INT) AS d FROM range(20)")
    sql(s"CREATE TABLE $db.dim USING DELTA AS SELECT id AS k, id * 10 AS v FROM range(4)")
    sql(s"CREATE MATERIALIZED VIEW $db.stored $policy AS SELECT k, v FROM $db.dim")
    sql(s"CREATE MATERIALIZED VIEW $db.viewed $policy AS SELECT k, v AS Value FROM $db.dim")
    val star =
      s"""SELECT f.id, f.k, s.v AS stored, v.Value AS viewed FROM $db.fact AS f
         |LEFT JOIN $db.stored AS s ON f.k = s.k LEFT JOIN $db.viewed AS v ON f.k = v.k""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $db.star $policy AS $star")
    val agg = s"SELECT s.v AS g, COUNT(*) AS n, SUM(f.id) AS t FROM $db.fact f JOIN $db.stored s ON f.k = s.k GROUP BY s.v"
    sql(s"CREATE MATERIALIZED VIEW $db.agg $policy AS $agg")
    val clocked =
      s"""SELECT d.day, s.v AS owner, COUNT(f.id) AS open FROM
         |(SELECT explode(sequence(current_date() - 5, current_date())) AS day) d
         |JOIN $db.fact f ON f.d <= d.day LEFT JOIN $db.stored s ON f.k = s.k GROUP BY d.day, s.v""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $db.clocked REFRESH POLICY AUTO AS $clocked")
    val views = Seq("star", "agg", "clocked")
    views.foreach(v => sql(s"REFRESH MATERIALIZED VIEW $db.$v"))
    views.foreach(v => traced(s"$v-noop")(sql(s"REFRESH MATERIALIZED VIEW $db.$v").collect()))
    sql(s"INSERT INTO $db.fact VALUES (100, 1, current_date())")
    sql(s"INSERT INTO $db.dim VALUES (4, 40)")
    Seq("stored", "viewed").foreach(v => sql(s"REFRESH MATERIALIZED VIEW $db.$v"))
    views.foreach(v => traced(s"$v-changed")(sql(s"REFRESH MATERIALIZED VIEW $db.$v").collect()))
    assertMvCorrect(s"$db.star", star)
    assertMvCorrect(s"$db.agg", agg)
    assertMvCorrect(s"$db.clocked", clocked)
  }
}
