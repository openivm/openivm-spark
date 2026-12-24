package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A global ROW_NUMBER whose ordering reaches the key the engine proves unique only through a column the view doesn't
  * output keeps that column hidden in the view's backing table (#374).
  */
class HiddenOrdinalKeyCdfSpec extends IvmParitySpecBase("hidden-ordinal-key") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  // The engineering regression-episode facts: the failure streaks of each suite, numbered over all rows. Streaks have
  // disjoint sequences, but the engine proves only the GROUP BY key, which STRUCT(*) reaches through
  // failure_streak_group, a column the view doesn't output.
  private def episodes(runs: String): String =
    s"""WITH streaks AS (
       | SELECT definition_id, suite_id, seq,
       |  seq - ROW_NUMBER() OVER (PARTITION BY definition_id, suite_id ORDER BY seq, STRUCT(*)) AS failure_streak_group
       | FROM $runs WHERE failed
       |), e AS (
       | SELECT definition_id, suite_id, failure_streak_group, MIN(seq) AS first_fail_sequence,
       |  MAX(seq) AS last_fail_sequence, COUNT(*) AS fail_count
       | FROM streaks GROUP BY definition_id, suite_id, failure_streak_group
       |)
       |SELECT CAST(ROW_NUMBER() OVER (ORDER BY e.definition_id, e.suite_id, e.first_fail_sequence, STRUCT(*)) AS INT)
       |  AS episode_key, e.definition_id, e.suite_id, e.first_fail_sequence, e.last_fail_sequence, e.fail_count
       |FROM e""".stripMargin

  private def cdfExact(view: String, start: Long): Unit = {
    val path     = mvDataLocation(view)
    val previous = spark.read.format("delta").option("versionAsOf", start).load(path)
    val current  = spark.read.format("delta").load(path)
    val feed =
      spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", start + 1).load(path)
    def images(kinds: String) = feed.where(s"_change_type IN ($kinds)").selectExpr(current.columns.toSeq: _*)
    val added                 = previous.union(images("'insert','update_postimage'"))
    val removed               = current.union(images("'delete','update_preimage'"))
    added.exceptAll(removed).count() shouldBe 0L
    removed.exceptAll(added).count() shouldBe 0L
  }

  it("keeps the streak group hidden and renumbers episodes as streaks grow, merge and leave") {
    sql("CREATE TABLE hok_runs (definition_id INT, suite_id STRING, seq BIGINT, failed BOOLEAN) USING DELTA")
    sql("""INSERT INTO hok_runs VALUES (1,'a',1,true),(1,'a',2,true),(1,'a',3,false),(1,'a',4,true),
          |(2,'b',1,true),(2,'b',2,false),(2,'b',3,true)""".stripMargin)
    val query = episodes("hok_runs")
    val long  = s"SELECT episode_key, definition_id, fail_count FROM ($query) WHERE fail_count > 1"
    sql(s"EXPLAIN CREATE MATERIALIZED VIEW hok_probe REFRESH POLICY INCREMENTAL STRICT AS $query")
      .head()
      .getAs[String]("plan") should include("The Materialized View can be incrementally refreshed.")
    sql(s"CREATE MATERIALIZED VIEW hok_episode $strict AS $query")
    sql("CREATE MATERIALIZED VIEW hok_long AS SELECT episode_key, definition_id, fail_count FROM hok_episode " +
      "WHERE fail_count > 1")
    spark.table("hok_episode").columns should not contain "openivm_ordinal_key_0"
    spark.read.format("delta").load(mvDataLocation("hok_episode")).columns should contain("openivm_ordinal_key_0")
    assertMvCorrect("hok_episode", query)
    assertMvCorrect("hok_long", long)

    def refreshed(change: String): Unit = withClue(s"after $change: ") {
      sql(change)
      val start = mvDataVersion("hok_episode")
      sql(s"REFRESH MATERIALIZED VIEW hok_episode EXPECT QUERY HASH '$hash' IF EXISTS")
        .head()
        .getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect("hok_episode", query)
      cdfExact("hok_episode", start)
      refreshMv("hok_long")
      assertMvCorrect("hok_long", long)
    }
    // A failure extends the last streak of suite a.
    refreshed("INSERT INTO hok_runs VALUES (1,'a',5,true)")
    // A definition before every other one shifts every key.
    refreshed("INSERT INTO hok_runs VALUES (0,'z',7,true)")
    // A run that now fails joins two streaks into one episode.
    refreshed("UPDATE hok_runs SET failed = true WHERE definition_id = 1 AND seq = 3")
    // Removing a definition closes the gap it leaves.
    refreshed("DELETE FROM hok_runs WHERE definition_id = 0")
    // A policy round trip keeps the hidden column, and STRICT accepts the view again.
    sql("ALTER MATERIALIZED VIEW hok_episode SET REFRESH POLICY AUTO")
    sql("ALTER MATERIALIZED VIEW hok_episode SET REFRESH POLICY INCREMENTAL STRICT")
    refreshed("INSERT INTO hok_runs VALUES (2,'b',4,true),(2,'b',5,true)")
  }
}
