package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.sql.catalyst.expressions.aggregate.{BloomFilterAggregate, Partial}
import org.apache.spark.sql.catalyst.plans.LeftSemi
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec
import org.apache.spark.sql.execution.joins.{BaseJoinExec, BudgetedHashJoinExec}
import org.apache.spark.sql.execution.{QueryExecution, SparkPlan}
import org.apache.spark.sql.util.QueryExecutionListener
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable

/** A window refresh broadcasts the measured key set it probes a lookup's input with (#573). Refreshes plan with
  * broadcasts off, so the probe was a shuffle join: it moved every input row ahead of the lookup's partial
  * aggregation, and a computed key was evaluated again in the exchange, the sort and the join.
  */
class WindowDomainBroadcastCdfSpec extends IvmParitySpecBase("window-domain-broadcast") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false", "spark.buffer.pageSize" -> "1m")
  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') REFRESH POLICY INCREMENTAL STRICT"
  private object Plans extends AdaptiveSparkPlanHelper

  private def norm(column: String) = s"regexp_replace(lower($column), '^[a-z]+://', '')"

  private def ranked(prefix: String, lookup: String, joinOn: String): String =
    s"""WITH $lookup
       |SELECT e.e_key, loc.k,
       |  ROW_NUMBER() OVER (PARTITION BY e.e_key ORDER BY loc.seen DESC NULLS LAST, STRUCT(*)) AS rn
       |FROM ${prefix}_e e LEFT JOIN loc ON $joinOn""".stripMargin

  private def tables(prefix: String, lookups: String, owners: String): Unit = {
    sql(s"CREATE TABLE ${prefix}_d (k STRING, path STRING, seen TIMESTAMP) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_e (e_key BIGINT, uri STRING) USING DELTA")
    sql(s"INSERT INTO ${prefix}_d VALUES $lookups")
    sql(s"INSERT INTO ${prefix}_e VALUES $owners")
  }

  /** Refreshes `name` incrementally and returns the physical plans of the rows it read for the affected partitions, or
    * of every step `captured` names.
    */
  private def refresh(name: String, captured: String => Boolean = _ == "window_selected_rows"): Seq[SparkPlan] = {
    val plans = mutable.Buffer.empty[SparkPlan]
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit =
        if (captured(funcName)) plans.synchronized(plans += qe.executedPlan)
      override def onFailure(funcName: String, qe: QueryExecution, error: Exception): Unit = ()
    }
    spark.listenerManager.register(listener)
    val outcome =
      try {
        val row = sql(s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$hash' IF EXISTS").head()
        OpenIvmCostCountBus.drain(spark.sparkContext)
        row.getAs[String]("outcome")
      } finally spark.listenerManager.unregister(listener)
    outcome shouldBe "incremental_executed"
    plans.synchronized(plans.toList)
  }

  // Every probe of the affected keys is a broadcast join.
  private def assertBroadcastProbes(plans: Seq[SparkPlan], rejected: Boolean = false): Unit = {
    plans should not be empty
    plans.foreach { plan =>
      val probes = plan.collect {
        case j: BaseJoinExec if j.joinType == LeftSemi         => j
        case j: BudgetedHashJoinExec if j.joinType == LeftSemi => j
      }
      withClue(plan.treeString) {
        probes should not be empty
        probes.foreach {
          case j: BudgetedHashJoinExec =>
            if (rejected) {
              j.metrics("dataSize").value shouldBe 0L
              j.metrics("fallback").value shouldBe 1L
            } else {
              j.metrics("dataSize").value should be > 0L
              j.metrics("dataSize").value should be <= j.domainBudget.get
              j.metrics("fallback").value shouldBe 0L
            }
          case other => fail(s"Unbudgeted probe: $other")
        }
      }
    }
  }

  it("discovers hashed owners from changed keys without ranking the lookup history") {
    sql("CREATE TABLE wdb_meter_seed (k STRING, label STRING) USING DELTA")
    sql("CREATE TABLE wdb_meter_obs (k STRING, ts INT, day STRING, stamp INT) USING DELTA")
    sql("INSERT INTO wdb_meter_seed VALUES (' A ', 'a'), ('a', 'duplicate'), ('c', 'seed')")
    sql("INSERT INTO wdb_meter_obs VALUES ('a', 2, 'day2', 1), ('b', 1, 'day1', 1)")
    val query = """WITH seeded AS (SELECT lower(trim(k)) AS k, label FROM wdb_meter_seed),
                  |latest AS (
                  |  SELECT k, day FROM (
                  |    SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC, stamp DESC, STRUCT(*)) AS rn
                  |    FROM wdb_meter_obs
                  |  ) ranked WHERE rn = 1
                  |), ids AS (SELECT k FROM seeded UNION SELECT k FROM latest)
                  |SELECT sha2(concat_ws('||', 'meter', ids.k), 256) AS meter_key, ids.k, s.label,
                  |       coalesce(o.day, 'none') AS event_day, sha2(concat_ws('||', 'meter', ids.k), 256) AS pk
                  |FROM ids LEFT JOIN seeded s ON ids.k = s.k LEFT JOIN latest o ON ids.k = o.k""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW wdb_meter $strict AS $query")
    val version = mvDataVersion("wdb_meter")
    sql("INSERT INTO wdb_meter_obs VALUES ('a', 1, 'late', 2)")
    val domains = refresh("wdb_meter", _ == "window_domain")
    assertMvCorrect("wdb_meter", query)
    mvDataVersion("wdb_meter") shouldBe version
    domains should not be empty
    domains.foreach { plan =>
      withClue(plan.treeString) {
        Plans.collect(plan) {
          case p if p.nodeName.contains("Window") || p.nodeName.contains("Join") => p
        } shouldBe empty
      }
    }
    sql("INSERT INTO wdb_meter_obs VALUES ('a', 2, 'changed', 2), ('d', 1, 'new', 1)")
    sql("UPDATE wdb_meter_seed SET k = 'b' WHERE label = 'duplicate'")
    refresh("wdb_meter")
    assertMvCorrect("wdb_meter", query)
    sql("DELETE FROM wdb_meter_obs WHERE stamp = 2 OR k = 'd'")
    refresh("wdb_meter")
    assertMvCorrect("wdb_meter", query)
  }

  describe("a window over a lookup grouped by its join key") {
    it("broadcasts the keys that probe a join grouped by a computed column") {
      tables(
        "wdb1",
        "('k1', 'HTTP://a/x', TIMESTAMP '2026-01-01 00:00:00'), ('k2', 'https://a/x', TIMESTAMP '2026-01-02 00:00:00'), " +
          "('k3', 'http://b/y', TIMESTAMP '2026-01-03 00:00:00'), ('k1', 'http://c/z', TIMESTAMP '2026-01-04 00:00:00')",
        "(1, 'http://a/x'), (2, 'http://b/y'), (3, 'http://d/w')"
      )
      sql("CREATE TABLE wdb1_t (k STRING, live BOOLEAN) USING DELTA")
      sql("INSERT INTO wdb1_t VALUES ('k1', true), ('k2', false), ('k3', true), ('k4', false)")
      val lookup =
        s"""hist AS (
           |  SELECT d.k, t.live, d.seen, ${norm("d.path")} AS match_key FROM wdb1_d d JOIN wdb1_t t ON d.k = t.k
           |),
           |loc AS (SELECT k, match_key, MAX(live) AS live, MAX(seen) AS seen FROM hist GROUP BY k, match_key)""".stripMargin
      val query = ranked("wdb1", lookup, s"${norm("e.uri")} = loc.match_key")
      sql(s"CREATE MATERIALIZED VIEW wdb1_v $strict AS $query")
      sql("INSERT INTO wdb1_d VALUES ('k4', 'http://A/x', TIMESTAMP '2026-01-05 00:00:00')")
      sql("INSERT INTO wdb1_e VALUES (4, 'https://b/y'), (5, 'http://c/z')")
      assertBroadcastProbes(refresh("wdb1_v"))
      assertMvCorrect("wdb1_v", query)
    }

    it("broadcasts the keys that match NULL computed keys null-safely") {
      tables(
        "wdb2",
        "('k1', NULL, TIMESTAMP '2026-01-01 00:00:00'), ('k2', 'http://a/x', TIMESTAMP '2026-01-02 00:00:00'), " +
          "('k3', NULL, TIMESTAMP '2026-01-03 00:00:00')",
        "(1, NULL), (2, 'http://a/x'), (3, 'http://b/y')"
      )
      val lookup =
        s"loc AS (SELECT k, ${norm("path")} AS match_key, MAX(seen) AS seen FROM wdb2_d GROUP BY k, ${norm("path")})"
      val query = ranked("wdb2", lookup, s"${norm("e.uri")} <=> loc.match_key")
      sql(s"CREATE MATERIALIZED VIEW wdb2_v $strict AS $query")
      sql("INSERT INTO wdb2_d VALUES ('k4', NULL, TIMESTAMP '2026-01-04 00:00:00')")
      sql("INSERT INTO wdb2_e VALUES (4, NULL), (5, 'http://b/y')")
      assertBroadcastProbes(refresh("wdb2_v"))
      assertMvCorrect("wdb2_v", query)
    }

    it("broadcasts the keys that probe a filtered lookup") {
      tables(
        "wdb3",
        "('k1', 'A', TIMESTAMP '2026-01-01 00:00:00'), ('k2', 'a', TIMESTAMP '2026-01-02 00:00:00'), " +
          "('k3', 'b', TIMESTAMP '2026-01-03 00:00:00'), ('k9', 'B', TIMESTAMP '2030-01-01 00:00:00')",
        "(1, 'a'), (2, 'B'), (3, 'c')"
      )
      val lookup =
        "loc AS (SELECT k, LOWER(path) AS match_key, MAX(seen) AS seen FROM wdb3_d " +
          "WHERE seen < TIMESTAMP '2027-01-01 00:00:00' GROUP BY k, LOWER(path))"
      val query = ranked("wdb3", lookup, "LOWER(e.uri) = loc.match_key")
      sql(s"CREATE MATERIALIZED VIEW wdb3_v $strict AS $query")
      sql(
        "INSERT INTO wdb3_d VALUES ('k4', 'A', TIMESTAMP '2026-01-04 00:00:00'), " +
          "('k8', 'c', TIMESTAMP '2031-01-01 00:00:00')"
      )
      sql("INSERT INTO wdb3_e VALUES (4, 'b'), (5, 'C')")
      assertBroadcastProbes(refresh("wdb3_v"))
      assertMvCorrect("wdb3_v", query)
      val budget = org.openivm.spark.optimizer.BroadcastBoundedSides.BudgetKey
      val before = spark.conf.getOption(budget)
      try {
        // The staged keys fit, so they are nominated. The table built of them, with its 1 KiB of slots, doesn't.
        spark.conf.set(budget, "512")
        sql("INSERT INTO wdb3_d VALUES ('k5', 'b', TIMESTAMP '2026-01-05 00:00:00')")
        sql("INSERT INTO wdb3_e VALUES (6, 'b')")
        assertBroadcastProbes(refresh("wdb3_v"), rejected = true)
        assertMvCorrect("wdb3_v", query)
      } finally before.fold(spark.conf.unset(budget))(spark.conf.set(budget, _))
    }

    it("broadcasts the keys that probe an outer join grouped by a computed key") {
      tables(
        "wdb4",
        "('k1', 'HTTP://a/x', TIMESTAMP '2026-01-01 00:00:00'), ('k2', 'http://b/y', TIMESTAMP '2026-01-02 00:00:00'), " +
          "('k5', 'https://a/x', TIMESTAMP '2026-01-03 00:00:00')",
        "(1, 'http://a/x'), (2, 'http://b/y'), (3, 'http://c/z')"
      )
      sql("CREATE TABLE wdb4_t (k STRING, live BOOLEAN) USING DELTA")
      sql("INSERT INTO wdb4_t VALUES ('k1', true), ('k2', false)")
      val lookup =
        s"""loc AS (
           |  SELECT d.k, ${norm("d.path")} AS match_key, MAX(t.live) AS live, MAX(d.seen) AS seen
           |  FROM wdb4_d d LEFT JOIN wdb4_t t ON d.k = t.k GROUP BY d.k, ${norm("d.path")}
           |)""".stripMargin
      val query = ranked("wdb4", lookup, s"${norm("e.uri")} = loc.match_key")
      sql(s"CREATE MATERIALIZED VIEW wdb4_v $strict AS $query")
      sql("INSERT INTO wdb4_d VALUES ('k6', 'http://C/z', TIMESTAMP '2026-01-04 00:00:00')")
      sql("INSERT INTO wdb4_e VALUES (4, 'https://a/x'), (5, 'http://c/z')")
      assertBroadcastProbes(refresh("wdb4_v"))
      assertMvCorrect("wdb4_v", query)
    }

    it("builds the filter of keys too large to broadcast in one task") {
      // Keys staged in 16 partitions sent 16 whole filters to the one task that merged them.
      val settings = Map(
        org.openivm.spark.optimizer.BroadcastBoundedSides.BudgetKey -> "1",
        "spark.sql.shuffle.partitions"                              -> "16",
        "spark.sql.adaptive.coalescePartitions.enabled"             -> "false",
        "spark.sql.optimizer.runtime.bloomFilter.maxNumBits"        -> "1000"
      )
      MvCommandHelper.withSessionConf(spark, settings) {
        sql("CREATE TABLE wdb5_d (k STRING, path STRING, seen TIMESTAMP) USING DELTA")
        sql("CREATE TABLE wdb5_e (e_key BIGINT, uri STRING) USING DELTA")
        sql(
          "INSERT INTO wdb5_d SELECT CONCAT('k', CAST(id % 300 AS STRING)), " +
            "CONCAT(CASE WHEN id % 2 = 0 THEN 'HTTP://h' ELSE 'https://h' END, CAST(id % 400 AS STRING)), " +
            "TIMESTAMP '2026-01-01 00:00:00' + make_interval(0, 0, 0, CAST(id % 90 AS INT)) FROM range(2000)"
        )
        sql("INSERT INTO wdb5_e SELECT id, CONCAT('http://h', CAST(id % 450 AS STRING)) FROM range(1500)")
        val lookup =
          s"loc AS (SELECT k, ${norm("path")} AS match_key, MAX(seen) AS seen FROM wdb5_d GROUP BY k, ${norm("path")})"
        val query = ranked("wdb5", lookup, s"${norm("e.uri")} = loc.match_key")
        sql(s"CREATE MATERIALIZED VIEW wdb5_v $strict AS $query")
        sql(
          "INSERT INTO wdb5_d SELECT CONCAT('k', CAST(id AS STRING)), CONCAT('http://h', CAST(id * 3 AS STRING)), " +
            "TIMESTAMP '2026-06-01 00:00:00' FROM range(150)"
        )
        sql("INSERT INTO wdb5_e SELECT id + 5000, CONCAT('http://h', CAST(id * 7 % 450 AS STRING)) FROM range(120)")
        val builders = refresh("wdb5_v", _ => true).flatMap { plan =>
          Plans
            .collectWithSubqueries(plan) { case a: BaseAggregateExec =>
              a.aggregateExpressions.filter(_.mode == Partial).map(_.aggregateFunction).collect {
                case bloom: BloomFilterAggregate =>
                  a.metrics("numOutputRows").value -> bloom.createAggregationBuffer().bitSize()
              }
            }
            .flatten
        }
        builders.map(_._1).distinct shouldBe Seq(1L)
        // Microsoft 3.5 reads back only whole 256-bit blocks. The configured cap must not split the last one.
        builders.foreach { case (_, width) =>
          withClue(s"Bloom filter width $width: ") {
            width should be > 0L
            width should be <= 1000L
            width % 256L shouldBe 0L
          }
        }
        assertMvCorrect("wdb5_v", query)
      }
    }
  }
}
