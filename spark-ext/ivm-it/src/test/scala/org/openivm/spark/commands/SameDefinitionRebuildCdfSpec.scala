package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{CdfWatermarkCatalog, MvCatalog, MvMetadata, RefreshPolicy}

/** A same-definition CREATE OR REPLACE, as dbt's --full-refresh issues, recomputes in place a view whose every refresh
  * could only recompute it, which INCREMENTAL STRICT refuses: one that records no watermark for its source
  * (cdf_watermark_missing), or whose source was overwritten since it last read it (source_replaced). It restated the
  * policy and kept such a view, so only DROP and CREATE recovered it under INCREMENTAL STRICT (#419). When that
  * recompute fails, as a cast under ANSI mode or a CHECK on the view's own table can make it, the statement raises its
  * error and the view keeps the policy it held, where the switch to AUTO used to stay (#453).
  */
class SameDefinitionRebuildCdfSpec extends SourceHistoryLossScenarios("same-definition-rebuild") {

  private def identity(view: String): (String, String) = {
    val location = meta(view).location
    location -> DeltaLog.forTable(spark, new Path(location)).update().metadata.id
  }

  /** Views of a STRING aggregate, a ROW_NUMBER window and an INT aggregate under AUTO and INCREMENTAL STRICT, each
    * refreshed once incrementally.
    */
  private def settled(prefix: String): Seq[(String, String, String)] = {
    val src = s"${prefix}_src"
    sql(s"CREATE TABLE $src (id INT, g STRING, v INT, owner STRING) USING DELTA")
    sql(
      s"INSERT INTO $src VALUES " +
        (1 to 40).map(i => s"($i, '${"abcde".charAt(i % 5)}', ${i * 7 % 23 + 1}, 'o${i % 4}')").mkString(", ")
    )
    val shapes = Seq(
      "agg" -> s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY g",
      "win" -> s"SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v DESC, id) AS rn FROM $src",
      "num" -> s"SELECT v, COUNT(*) AS n FROM $src GROUP BY v"
    )
    val views = for {
      (code, query)    <- shapes
      (policy, suffix) <- Seq("AUTO" -> "a", "INCREMENTAL STRICT" -> "s")
    } yield {
      val view = s"${prefix}_${code}_$suffix"
      create(view, policy, query)
      (view, query, policy)
    }
    sql(s"INSERT INTO $src VALUES (41, 'a', 9, 'o1')")
    sql(s"UPDATE $src SET v = v + 1 WHERE id IN (3, 7)")
    views.foreach { case (view, query, _) =>
      withClue(s"$view: ") {
        refresh(view)._1 shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
    views
  }

  /** In a new session a same-SQL CREATE OR REPLACE recomputes each AUTO view in place, and INCREMENTAL STRICT refuses
    * to refresh without writing, naming one of `reasons`, until such a CREATE OR REPLACE recomputes it in place.
    */
  private def rebuiltByReplace(views: Seq[(String, String, String)], reasons: Seq[String]): Unit = {
    ExactTextCdf.forgetProofsForTesting()
    views.foreach { case (view, query, policy) =>
      withClue(s"$view: ") {
        if (policy == "INCREMENTAL STRICT") {
          val version = backingVersion(view)
          val refused = intercept[Exception](refresh(view))
          withClue(s"${refused.getMessage}: ")(reasons.exists(refused.getMessage.contains) shouldBe true)
          backingVersion(view) shouldBe version
        }
        val before = identity(view)
        create(view, policy, query, orReplace = true)
        identity(view) shouldBe before
        assertMvCorrect(view, query)
      }
    }
  }

  it("rebuilds a view that records no watermark for its source") {
    val views = settled("sdw")
    views.foreach { case (view, _, _) =>
      val recorded   = meta(view)
      val unrecorded = recorded.properties.filterNot(_._1.startsWith(MvMetadata.WatermarkKeyPrefix))
      MvCatalog.upsert(spark, recorded.copy(properties = unrecorded))
      CdfWatermarkCatalog.removeSources(spark, MvCommandHelper.metaName(recorded.name), recorded.sourceTables)
    }
    sql("INSERT INTO sdw_src VALUES (42, 'b', 5, 'o2')")
    rebuiltByReplace(
      views,
      Seq(
        "INCREMENTAL STRICT refuses a full refresh",
        "INCREMENTAL STRICT CDF watermark disagrees with the committed source cut"
      )
    )
    incremental("sdw", views)
  }

  it("rebuilds a view whose source was overwritten since it last read it") {
    val views = settled("sdo")
    sql(
      "INSERT OVERWRITE sdo_src VALUES " +
        (1 to 30).map(i => s"($i, '${"abcd".charAt(i % 4)}', ${i * 5 % 17 + 2}, 'o${i % 3}')").mkString(", ")
    )
    rebuiltByReplace(views, Seq("INCREMENTAL STRICT refuses a full refresh"))
    incremental("sdo", views)
  }

  /** Runs `body` with ANSI casts, which raise on a value they cannot cast. */
  private def withAnsi(body: => Unit): Unit = {
    val key      = "spark.sql.ansi.enabled"
    val previous = spark.conf.getOption(key)
    spark.conf.set(key, "true")
    try body
    finally previous.fold(spark.conf.unset(key))(spark.conf.set(key, _))
  }

  private def messages(failure: Throwable): String =
    Iterator.iterate(failure)(_.getCause).takeWhile(_ != null).map(e => String.valueOf(e.getMessage)).mkString(" | ")

  /** A same-SQL CREATE OR REPLACE under `policy` whose in-place recompute fails with `error` raises that error and
    * leaves `view`'s policy and table as they were.
    */
  private def failsKeepingPolicy(view: String, policy: String, query: String, error: String): Unit = {
    val (held, version) = (meta(view).refreshPolicy, backingVersion(view))
    val failed          = intercept[Exception](create(view, policy, query, orReplace = true))
    messages(failed) should include(error)
    meta(view).refreshPolicy shouldBe held
    backingVersion(view) shouldBe version
  }

  /** `view` still refreshes under INCREMENTAL STRICT, which refuses before any write the recompute its overwritten
    * source needs, and its same-SQL CREATE OR REPLACE then recomputes it in place.
    */
  private def stillStrict(view: String, query: String): Unit = {
    val version = backingVersion(view)
    intercept[Exception](refresh(view)).getMessage should include("INCREMENTAL STRICT refuses a full refresh")
    backingVersion(view) shouldBe version
    create(view, "INCREMENTAL STRICT", query, orReplace = true)
    meta(view).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    assertMvCorrect(view, query)
  }

  it("keeps INCREMENTAL STRICT when the recompute fails a cast under ANSI mode") {
    withAnsi {
      sql("CREATE TABLE sdc_src (id INT, v STRING) USING DELTA")
      sql("INSERT INTO sdc_src VALUES (1, '10'), (2, '20')")
      val query = "SELECT id, CAST(v AS INT) AS n FROM sdc_src"
      create("sdc_mv", "INCREMENTAL STRICT", query)
      sql("INSERT INTO sdc_src VALUES (3, '30')")
      refresh("sdc_mv")._1 shouldBe "incremental_executed"
      sql("INSERT OVERWRITE sdc_src VALUES (1, '10'), (2, 'twenty'), (3, '30')")
      failsKeepingPolicy("sdc_mv", "INCREMENTAL STRICT", query, "CAST_INVALID_INPUT")
      sql("UPDATE sdc_src SET v = '20' WHERE id = 2")
      stillStrict("sdc_mv", query)
    }
  }

  it("keeps the policy a view held, not the statement's, when a CHECK on its own table fails the recompute") {
    sql("CREATE TABLE sdk_src (g STRING, v INT) USING DELTA")
    sql("INSERT INTO sdk_src VALUES ('a', 1), ('b', 2)")
    val query = "SELECT g, SUM(v) AS s FROM sdk_src GROUP BY g"
    create("sdk_mv", "INCREMENTAL STRICT", query)
    val table = s"delta.`${meta("sdk_mv").location}`"
    sql(s"ALTER TABLE $table ADD CONSTRAINT small CHECK (s < 100)")
    acknowledgeTarget("sdk_mv")
    sql("INSERT OVERWRITE sdk_src VALUES ('a', 1), ('b', 500)")
    failsKeepingPolicy("sdk_mv", "INCREMENTAL", query, "CHECK constraint small")
    sql(s"ALTER TABLE $table DROP CONSTRAINT small")
    acknowledgeTarget("sdk_mv")
    stillStrict("sdk_mv", query)
  }
}
