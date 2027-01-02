package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.Random

/** Ranked lookups of a ranked lookup, over tables that every batch publishes again with new times. */
class RankedLookupValuesCdfSpec extends IvmParitySpecBase("ranked-lookup-values") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey          -> "true",
    FeatureGate.StateSyncAsyncEnabledKey   -> "false",
    "spark.sql.autoBroadcastJoinThreshold" -> "1"
  )
  private val hash = "0123456789abcdef0123456789abcdef"
  private val policy =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  private def create(p: String): Unit = {
    sql(s"CREATE TABLE ${p}_facts (id STRING, sub STRING, at INT, name STRING) USING DELTA")
    sql(
      s"CREATE TABLE ${p}_subs (sub STRING, tenant_key STRING, at TIMESTAMP, pk STRING, extra MAP<STRING, INT>) USING DELTA"
    )
    sql(
      s"CREATE TABLE ${p}_tenants (tenant_key STRING, score DOUBLE, tenant STRING, at TIMESTAMP, pk STRING) USING DELTA"
    )
  }

  private def query(p: String): String = {
    def latest(table: String, key: String, value: String, more: String) =
      s"""SELECT $key, $value FROM (
         |  SELECT $key, $value, ROW_NUMBER() OVER (PARTITION BY $key ORDER BY at DESC, pk DESC$more) AS rn
         |  FROM $table
         |) t WHERE rn = 1""".stripMargin
    s"""WITH base AS (
       |  SELECT id, sub, name FROM (
       |    SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY at DESC, name DESC) AS rn FROM ${p}_facts
       |  ) f WHERE rn = 1
       |),
       |s AS (${latest(s"${p}_subs", "sub", "tenant_key", ", STRUCT(sub, tenant_key) DESC")}),
       |t AS (${latest(s"${p}_tenants", "tenant_key", "tenant", ", STRUCT(*) DESC")})
       |SELECT DISTINCT b.id, b.sub, b.name, t.tenant FROM base b
       |LEFT JOIN s ON b.sub = s.sub LEFT JOIN t ON s.tenant_key = t.tenant_key""".stripMargin
  }

  private def refresh(view: String, query: String): Map[String, String] = {
    val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    receipt.getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(view, query)
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == receipt.getAs[String]("refresh_id"))
      .map(s => s.stepName -> s.detail)
      .toMap
  }
  private val Idle = "scope=affected_partitions;changed_keys=0;selected_rows=0"

  it("reaches no row of the view when every lookup row only gets a new time") {
    create("rlv_quiet")
    sql("INSERT INTO rlv_quiet_facts SELECT concat('r', id), concat('s', id % 200), 1, 'n' FROM range(1000)")
    sql(
      """INSERT INTO rlv_quiet_subs SELECT concat('s', id), concat('t', id % 50), timestamp_seconds(1), concat('p', id), map('a', 1)
          |FROM range(200)""".stripMargin
    )
    sql("INSERT INTO rlv_quiet_subs VALUES (NULL, 't1', timestamp_seconds(1), 'null', NULL)")
    sql(
      "INSERT INTO rlv_quiet_tenants (tenant_key, tenant, at, pk, score) SELECT concat('t', id), concat('T', id), timestamp_seconds(1), concat('p', id), 0.5D FROM range(50)"
    )
    sql(s"CREATE MATERIALIZED VIEW rlv_quiet_view $policy AS ${query("rlv_quiet")}")
    val version = mvDataVersion("rlv_quiet_view")
    Seq("subs", "tenants").foreach(t => sql(s"UPDATE rlv_quiet_$t SET at = timestamp_seconds(2), pk = concat(pk, 'x')"))
    val idle = refresh("rlv_quiet_view", query("rlv_quiet"))
    withClue(s"$idle: ")(idle.get("window_execution_scope") shouldBe Some(Idle))
    mvDataVersion("rlv_quiet_view") shouldBe version

    sql("UPDATE rlv_quiet_subs SET at = timestamp_seconds(3), tenant_key = if(sub = 's7', 't9', tenant_key)")
    val moved = refresh("rlv_quiet_view", query("rlv_quiet"))
    withClue(s"$moved: ") {
      moved("window_execution_scope") shouldBe "scope=affected_partitions;changed_keys=5;selected_rows=5"
    }
  }

  it("sees the first row change by a column that only STRUCT(*) orders by") {
    create("rlv_hidden")
    sql("INSERT INTO rlv_hidden_facts VALUES ('r', 's', 1, 'n')")
    sql("INSERT INTO rlv_hidden_subs VALUES ('s', 't', timestamp_seconds(1), 'p', NULL)")
    sql(
      "INSERT INTO rlv_hidden_tenants VALUES ('t', 9D, 'A', timestamp_seconds(1), 'p'), ('t', 5D, 'B', timestamp_seconds(1), 'p')"
    )
    sql(s"CREATE MATERIALIZED VIEW rlv_hidden_view $policy AS ${query("rlv_hidden")}")
    sql("UPDATE rlv_hidden_tenants SET score = 10D WHERE tenant = 'B'")
    refresh("rlv_hidden_view", query("rlv_hidden")) should contain key "window_lookup_versions"
    spark.table("rlv_hidden_view").select("tenant").head().getString(0) shouldBe "B"
  }

  it("equals a recompute while keys repeat, move, vanish and return") {
    val random = new Random(20270102L)
    create("rlv_random")
    def pick(values: String*): String = values(random.nextInt(values.size))
    def sub                           = pick("'a'", "'b'", "'c'", "'A'", "'a '", "NULL")
    def key                           = pick("'x'", "'y'", "'z'", "NULL")
    def time                          = s"timestamp_seconds(${random.nextInt(4)})"
    sql(
      "INSERT INTO rlv_random_subs SELECT sub, key, timestamp_seconds(1), '1', NULL " +
        "FROM VALUES ('a', 'x'), ('b', 'y'), ('c', 'x'), ('A', 'z'), ('a ', NULL), (NULL, 'y') AS t(sub, key)"
    )
    sql(
      "INSERT INTO rlv_random_tenants (tenant_key, tenant, at, pk, score) SELECT key, value, timestamp_seconds(1), '1', 0.5D " +
        "FROM VALUES ('x', 'X'), ('y', NULL), (NULL, 'N') AS t(key, value)"
    )
    sql(s"INSERT INTO rlv_random_facts VALUES ${(1 to 12).map(i => s"('r$i', $sub, 1, 'n')").mkString(", ")}")
    sql(s"CREATE MATERIALIZED VIEW rlv_random_view $policy AS ${query("rlv_random")}")
    def retime(table: String, batch: Int) =
      s"UPDATE rlv_random_$table SET at = timestamp_seconds(${10 + batch}), pk = ${pick("'1'", "'2'")}"
    var checked = 0
    var idle    = 0
    (1 to 12).foreach { batch =>
      // The whole lookup gets new times in every batch. What else happens has to show.
      val other = random.nextInt(8) match {
        case 0 | 1 => Nil
        case 2     => Seq(s"INSERT INTO rlv_random_subs VALUES ($sub, $key, $time, '3', NULL)")
        case 3 =>
          Seq(
            s"INSERT INTO rlv_random_tenants (tenant_key, tenant, at, pk, score) VALUES ($key, ${pick("'X'", "'Y'", "NULL")}, $time, '3', ${random
                .nextInt(4)}D)"
          )
        case 4 => Seq(s"DELETE FROM rlv_random_tenants WHERE tenant_key <=> $key")
        case 5 =>
          Seq(s"UPDATE rlv_random_tenants SET tenant = ${pick("'X'", "'Y'", "NULL")} WHERE tenant_key <=> $key")
        case 6 =>
          Seq(s"UPDATE rlv_random_tenants SET score = ${random.nextInt(4)}D WHERE tenant <=> ${pick("'X'", "'Y'")}")
        case _ => Seq(s"INSERT INTO rlv_random_facts VALUES ('r${random.nextInt(14)}', $sub, $batch, 'm')")
      }
      val changes = random.shuffle(Seq(retime("subs", batch), retime("tenants", batch)) ++ other)
      changes.foreach(sql(_))
      withClue(s"batch $batch: ${changes.mkString("; ")}: ") {
        val steps = refresh("rlv_random_view", query("rlv_random"))
        if (steps.contains("window_lookup_versions")) checked += 1
        if (steps.get("window_execution_scope").contains(Idle)) idle += 1
      }
    }
    withClue(s"checked=$checked idle=$idle: ") {
      checked shouldBe 12
      idle should be > 2
      idle should be < 12
    }
  }
}
