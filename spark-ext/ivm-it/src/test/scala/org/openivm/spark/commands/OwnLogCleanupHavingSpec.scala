package org.openivm.spark.commands

import org.openivm.spark.parity.base.{CdfMode, InterceptMode}

/** An AGGREGATE_HAVING view keeps every group in its Delta table and filters them in its public view; a view that reads
  * it compiles as FULL_REFRESH. Each view's table checkpoints at every commit, so log cleanup can follow any commit
  * once its log is older than `delta.logRetentionDuration` (#348).
  */
abstract class OwnLogCleanupHavingScenarios extends OwnLogCleanupScenarios("own-log-cleanup-having") {

  private def having(src: String) = s"SELECT g, SUM(v) AS s FROM $src GROUP BY g HAVING SUM(v) > 25"

  private def reads(reader: String, oracle: String): Unit = {
    refresh(reader)
    assertMvCorrect(reader, oracle)
  }

  // The refresh commits and stops before it publishes them.
  private def stop(mv: String): Unit = {
    val recorded = meta(mv).lastVersion
    intercept[RuntimeException] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("stopped"))(refresh(mv))
    }.getMessage should include("stopped")
    meta(mv).lastVersion shouldBe recorded
    mvDataVersion(mv) should be > recorded
  }

  // The operations of the commits to `mv`'s table after `version`.
  private def operations(mv: String, version: Long): Seq[String] =
    spark
      .sql(s"DESCRIBE HISTORY delta.`${meta(mv).location}`")
      .collect()
      .collect { case r if r.getAs[Long]("version") > version => r.getAs[String]("operation") }
      .toSeq

  // dbt's --full-refresh: CREATE OR REPLACE with the same definition and policy.
  private def replace(mv: String, query: String, strict: Boolean = false): Unit = {
    val key = MaterializedViewLifecycle.QueryHashKey
    sql(
      s"CREATE OR REPLACE MATERIALIZED VIEW $mv TBLPROPERTIES ('$key'='${meta(mv).properties(key)}') " +
        (if (strict) "REFRESH POLICY INCREMENTAL STRICT " else "") + s"AS $query"
    )
  }

  it("refreshes HAVING views incrementally after their own log cleanup removed the version they started from") {
    val src   = source("olhn")
    val query = having(src)
    val views = Seq("olhn_auto" -> false, "olhn_strict" -> true)
    views.foreach { case (mv, strict) => create(mv, query, strict) }
    create("olhn_read", "SELECT * FROM olhn_auto")
    reads("olhn_read", s"SELECT * FROM ($query) h")
    views.foreach { case (mv, _) => age(mv, meta(mv).lastVersion) }
    newProcess()
    sql(s"INSERT INTO $src VALUES (5,'c',30),(6,'d',7)")
    sql(s"UPDATE $src SET v = v + 1 WHERE id = 2")
    sql(s"DELETE FROM $src WHERE id = 3")
    views.foreach { case (mv, _) =>
      val recorded = meta(mv).lastVersion
      refreshed(Seq(mv -> query))
      withClue(mv)(commits(mv).head should be > recorded)
    }
    reads("olhn_read", s"SELECT * FROM ($query) h")
  }

  it("recovers HAVING and grouped views a month after their refresh stopped, and the HAVING view's reader follows") {
    val src    = source("olhm")
    val query  = having(src)
    val oracle = s"SELECT * FROM ($query) h"
    val views  = Seq("olhm_auto" -> query, "olhm_strict" -> query, "olhm_grp" -> aggregate(src))
    views.foreach { case (mv, q) => create(mv, q, strict = mv.endsWith("_strict")) }
    create("olhm_read", "SELECT * FROM olhm_auto")
    sql(s"INSERT INTO $src VALUES (5,'c',5)")
    refreshed(views)
    reads("olhm_read", oracle)
    sql(s"UPDATE $src SET v = v + 30 WHERE id = 5")
    val stopped = views.map { case (mv, _) =>
      stop(mv)
      age(mv, mvDataVersion(mv))
      mv -> mvDataVersion(mv)
    }.toMap
    newProcess()
    sql(s"DELETE FROM $src WHERE id = 3")
    refreshed(views)
    // Each stopped refresh marked its final commit, so the next refresh publishes it rather than restoring (#389).
    views.foreach { case (mv, _) => withClue(mv)(operations(mv, stopped(mv)) should not contain "RESTORE") }
    reads("olhm_read", oracle)
    sql(s"UPDATE $src SET v = v + 1 WHERE id = 1")
    sql(s"INSERT INTO $src VALUES (6,'b',60)")
    refreshed(views)
    reads("olhm_read", oracle)
  }

  it("recovers stopped HAVING views on a same-SQL CREATE OR REPLACE once log cleanup removed their recorded version") {
    val src            = source("olhr")
    val query          = having(src)
    val oracle         = s"SELECT * FROM ($query) h"
    val (auto, strict) = ("olhr_auto", "olhr_strict")
    create(auto, query)
    create(strict, query, strict = true)
    create("olhr_read", s"SELECT * FROM $auto")
    sql(s"INSERT INTO $src VALUES (5,'c',5)")
    refreshed(Seq(auto -> query, strict -> query))
    reads("olhr_read", oracle)
    sql(s"UPDATE $src SET v = v + 30 WHERE id = 5")
    val stopped = Seq(auto, strict).map { mv =>
      val recorded = meta(mv).lastVersion
      age(mv, recorded)
      newProcess()
      stop(mv)
      withClue(mv)(commits(mv).head should be > recorded)
      mv -> mvDataVersion(mv)
    }.toMap
    sql(s"DELETE FROM $src WHERE id = 3")

    // Each stopped refresh marked its final commit, so the CREATE OR REPLACE publishes it instead of restoring the
    // version log cleanup removed, which INCREMENTAL STRICT could only refuse (#389).
    Seq(auto -> false, strict -> true).foreach { case (mv, isStrict) =>
      replace(mv, query, isStrict)
      withClue(mv)(operations(mv, stopped(mv)) should not contain "RESTORE")
      assertMvCorrect(mv, query)
      meta(mv).lastVersion shouldBe mvDataVersion(mv)
    }
    reads("olhr_read", oracle)

    sql(s"UPDATE $src SET v = v + 1 WHERE id = 1")
    sql(s"INSERT INTO $src VALUES (6,'b',60)")
    refreshed(Seq(auto -> query, strict -> query))
    reads("olhr_read", oracle)
  }
}

class OwnLogCleanupHavingCdfSpec extends OwnLogCleanupHavingScenarios with CdfMode

// InterceptMode overrides the CDF mode that OwnLogCleanupScenarios mixes in.
class OwnLogCleanupHavingSpec extends OwnLogCleanupHavingScenarios with InterceptMode
