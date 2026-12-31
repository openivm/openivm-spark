package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.{col, when}
import org.apache.spark.sql.types.{DataType, DecimalType, LongType}
import org.openivm.spark.common.{
  DeltaSourceChanges,
  DeltaSourcePolicy,
  DeltaTableVersion,
  FeatureGate,
  LogInputs,
  MvCatalog,
  RefreshPolicy
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Views whose sources changed in ways each refresh of an INCREMENTAL STRICT view refuses, naming REFRESH ... FULL: a
  * Bronze table rewritten with a read column at a wider type, a source dropped and created again, change rows VACUUM
  * removed and a source overwritten. A CREATE IF NOT EXISTS that restates the view runs that statement once, and the
  * views that read it keep refreshing exactly. AUTO and INCREMENTAL rebuild a view a read column of changed type at
  * their next REFRESH rather than refuse it. A view with a Delta subscription, which REFRESH ... FULL refuses, keeps
  * its typed DROP and CREATE remedy under every policy.
  */
class SourceChangeCineCdfSpec extends IvmParitySpecBase("source-change-cine") with CdfMode with CdfAgeFixture {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                    -> "false",
    FeatureGate.ProfileRefreshKey                           -> "true",
    FeatureGate.StatePathKey                                -> s"$warehouseDir/state",
    "spark.databricks.delta.retentionDurationCheck.enabled" -> "false"
  )

  private val hash   = "0123456789abcdef0123456789abcdef"
  private val strict = "INCREMENTAL STRICT"
  // The reason of a rebuild that adopts its sources' new column types.
  private val retypedReason = "source_schema_changed"

  private def ident(view: String)          = spark.sessionState.sqlParser.parseTableIdentifier(view)
  private def meta(view: String)           = MvCatalog.lookup(spark, ident(view)).get
  private def backingVersion(view: String) = DeltaLog.forTable(spark, new Path(meta(view).location)).update().version

  // A CREATE IF NOT EXISTS that restates the view, with the query hash it records.
  private def cine(view: String, query: String, policy: String = strict, digest: String = hash): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES " +
        s"('${MaterializedViewLifecycle.QueryHashKey}'='$digest') REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> row.getAs[String]("reason")
  }

  private def profile(view: String) =
    sql("SHOW OPENIVM REFRESH PROFILE").collect().filter(_.getAs[String]("view_name").endsWith(view)).toSeq

  /** The refreshes that rebuilt `view`. */
  private def rebuilds(view: String): Seq[String] =
    profile(view)
      .filter { r =>
        r.getAs[String]("step_name") == "total_refresh" &&
        Option(r.getAs[String]("detail")).exists(_.contains("outcome=full_refresh_executed"))
      }
      .map(_.getAs[String]("refresh_id"))
      .distinct

  /** The rebuild of `view` with its recorded reason and policy, and each source it re-baselined, with why. */
  private def rebuilt(view: String): (String, String, String) = {
    val id       = rebuilds(view).head
    val recorded = new ObjectMapper().readTree(RefreshEvidence.evidence(spark, view, id))
    sql(s"VERIFY MATERIALIZED VIEW $view AT REFRESH '$id'").head().getAs[String]("status") shouldBe "PASS"
    val rebaselined = profile(view)
      .filter(r => r.getAs[String]("refresh_id") == id && r.getAs[String]("step_name") == "cdf_rebaseline")
      .flatMap(r => Option(r.getAs[String]("detail")))
      .mkString(";")
    (recorded.path("reason").asText(), recorded.path("policy").asText(), rebaselined)
  }

  /** Rewrites Bronze `table` as a pull whose definition changed does: every row again, with `columns` at their new
    * types, and integral values of `a` rows that only BIGINT holds.
    */
  private def rewrite(table: String, columns: (String, DataType)*): Unit = {
    val location = DeltaTableVersion.requireSnapshot(spark, table).deltaLog.dataPath.toString
    columns
      .foldLeft(spark.table(table)) { case (rows, (column, typed)) =>
        val widened = col(column).cast(typed)
        rows.withColumn(
          column,
          if (typed == LongType) when(col("k") === "a", widened * 10000000000L).otherwise(widened) else widened
        )
      }
      .localCheckpoint()
      .write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
      .save(location)
  }

  private def typedAsDefined(view: String, query: String): Unit =
    spark.table(view).schema.map(f => f.name -> f.dataType) shouldBe
      spark.sql(query).schema.map(f => f.name -> f.dataType)

  /** Each view's CREATE IF NOT EXISTS, then its REFRESH, then its reader's. */
  private def restateAndRefresh(views: Seq[(String, String, String, String)], policy: String = strict): Unit =
    views.foreach { case (view, query, reader, readerQuery) =>
      withClue(s"$view: ") {
        cine(view, query, policy)
        refresh(view)
        cine(reader, readerQuery, policy)
        refresh(reader)
        assertMvCorrect(view, query)
        assertMvCorrect(reader, readerQuery)
      }
    }

  /** A later run after `change`: no rebuild, and incremental refreshes of each view and its reader. */
  private def incrementally(views: Seq[(String, String, String, String)], change: String): Unit = {
    sql(change)
    views.foreach { case (view, query, reader, readerQuery) =>
      withClue(s"$view after $change: ") {
        val (kept, built) = (backingVersion(view), (rebuilds(view), rebuilds(reader)))
        cine(view, query, meta(view).refreshPolicy.sql)
        backingVersion(view) shouldBe kept
        refresh(view)._1 shouldBe "incremental_executed"
        cine(reader, readerQuery, meta(reader).refreshPolicy.sql)
        refresh(reader)._1 shouldBe "incremental_executed"
        (rebuilds(view), rebuilds(reader)) shouldBe built
        assertMvCorrect(view, query)
        assertMvCorrect(reader, readerQuery)
      }
    }
  }

  /** `view` holds what a fresh CREATE of `query` holds: its table's column types and rows, and its public rows. */
  private def matchesFresh(view: String, query: String): Unit = withClue(s"$view against a fresh CREATE: ") {
    val fresh = s"${view}_fresh"
    cine(fresh, query)
    def table(name: String) = spark.read.format("delta").load(meta(name).location)
    table(view).schema.map(f => f.name -> f.dataType) shouldBe table(fresh).schema.map(f => f.name -> f.dataType)
    Seq(table(view) -> table(fresh), spark.table(view) -> spark.table(fresh)).foreach { case (held, created) =>
      (held.exceptAll(created).count(), created.exceptAll(held).count()) shouldBe ((0L, 0L))
    }
    sql(s"DROP MATERIALIZED VIEW $fresh")
  }

  /** Views of Bronze `table`, read through STRICT readers, that each refresh refuses once `columns` change type:
    * the next run's restatement rebuilds each once, with `fresh` as a fresh CREATE would, and the runs after it
    * refresh every view incrementally.
    */
  private def widened(
      table: String,
      views: Seq[(String, String, String, String)],
      columns: Seq[(String, DataType)],
      changes: Seq[String],
      fresh: Boolean = false
  ): Unit = {
    restateAndRefresh(views)
    rewrite(table, columns: _*)
    views.foreach { case (view, _, _, _) =>
      intercept[AnalysisException](refresh(view)).getMessage should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
    }
    views.foreach { case (view, query, reader, readerQuery) =>
      withClue(s"$view after the rewrite: ") {
        val before = backingVersion(view)
        cine(view, query)
        backingVersion(view) should be > before
        rebuilds(view) should have size 1
        refresh(view)
        meta(view).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
        typedAsDefined(view, query)
        assertMvCorrect(view, query)
        cine(reader, readerQuery)
        refresh(reader)
        typedAsDefined(reader, readerQuery)
        assertMvCorrect(reader, readerQuery)
        rebuilt(view) shouldBe ((retypedReason, strict, ""))
        if (fresh) matchesFresh(view, query)
      }
    }
    changes.foreach(incrementally(views, _))
  }

  it("rebuilds once, at CREATE IF NOT EXISTS, STRICT views whose Bronze source widened a read column, and readers") {
    sql("CREATE TABLE scc_bronze (k STRING, v INT, w INT) USING DELTA")
    sql("INSERT INTO scc_bronze VALUES ('a', 1, 10), ('a', 2, 20), ('b', 3, 30), ('c', 4, 40)")
    widened(
      "scc_bronze",
      Seq(
        (
          "scc_max",
          "SELECT k, MAX(v) AS v, COUNT(*) AS n FROM scc_bronze GROUP BY k",
          "scc_max_r",
          "SELECT k, v, n FROM scc_max WHERE n > 0"
        ),
        (
          "scc_sum",
          "SELECT k, SUM(v) AS s, SUM(w) AS t FROM scc_bronze GROUP BY k",
          "scc_sum_r",
          "SELECT k, t FROM scc_sum"
        )
      ),
      Seq("v" -> LongType),
      Seq(
        "INSERT INTO scc_bronze VALUES ('a', 30000000000, 7), ('d', 5, 50)",
        "UPDATE scc_bronze SET v = v + 1 WHERE k = 'b'",
        "DELETE FROM scc_bronze WHERE k = 'c'"
      )
    )
    // A reader of a column whose type changed rebuilds the same way; one whose columns kept theirs follows.
    rebuilt("scc_max_r") shouldBe ((retypedReason, strict, ""))
    rebuilds("scc_sum_r") shouldBe empty
  }

  it("rebuilds once, at CREATE IF NOT EXISTS, STRICT views of a DECIMAL whose scale grew, as a fresh CREATE") {
    sql("CREATE TABLE scc_d_bronze (k STRING, d DECIMAL(10,2)) USING DELTA")
    sql("INSERT INTO scc_d_bronze VALUES ('a', 1.25), ('a', 2.50), ('b', 3.75), ('c', 4.00)")
    val views = Seq(
      (
        "scc_avg",
        "SELECT k, AVG(d) AS m, COUNT(*) AS n FROM scc_d_bronze GROUP BY k",
        "scc_avg_r",
        "SELECT k, m FROM scc_avg WHERE n > 0"
      ),
      (
        "scc_div",
        "SELECT k, SUM(d) / COUNT(*) AS q, COUNT(*) AS n FROM scc_d_bronze GROUP BY k",
        "scc_div_r",
        "SELECT k, q FROM scc_div WHERE n > 0"
      )
    )
    widened(
      "scc_d_bronze",
      views,
      Seq("d" -> DecimalType(14, 4)),
      Seq(
        "INSERT INTO scc_d_bronze VALUES ('a', 123456.7891), ('d', 0.0001)",
        "UPDATE scc_d_bronze SET d = d * 2 WHERE k = 'b'"
      ),
      fresh = true
    )
    rebuilt("scc_avg_r") shouldBe ((retypedReason, strict, ""))
    views.foreach { case (view, query, _, _) => matchesFresh(view, query) }
  }

  it("rebuilds AUTO and INCREMENTAL views whose source widened a read column at their next REFRESH, once") {
    sql("CREATE TABLE scc_a_bronze (k STRING, v INT) USING DELTA")
    sql("INSERT INTO scc_a_bronze VALUES ('a', 1), ('a', 2), ('b', 3)")
    val query = "SELECT k, MAX(v) AS v, COUNT(*) AS n FROM scc_a_bronze GROUP BY k"
    val views = Seq("AUTO" -> "scc_a_auto", "INCREMENTAL" -> "scc_a_inc").map { case (policy, view) =>
      (policy, (view, query, s"${view}_r", s"SELECT k, v FROM $view WHERE n > 0"))
    }
    views.foreach { case (policy, view) => restateAndRefresh(Seq(view), policy) }
    rewrite("scc_a_bronze", "v" -> LongType)
    views.foreach { case (policy, (view, query, reader, readerQuery)) =>
      withClue(s"$view: ") {
        val before = backingVersion(view)
        cine(view, query, policy)
        backingVersion(view) shouldBe before
        refresh(view) shouldBe ("full_refresh_executed" -> retypedReason)
        typedAsDefined(view, query)
        assertMvCorrect(view, query)
        cine(reader, readerQuery, policy)
        refresh(reader) shouldBe ("full_refresh_executed" -> retypedReason)
        typedAsDefined(reader, readerQuery)
        assertMvCorrect(reader, readerQuery)
      }
    }
    incrementally(views.map(_._2), "INSERT INTO scc_a_bronze VALUES ('a', 40000000000), ('c', 4)")
  }

  it("rebuilds once, at CREATE IF NOT EXISTS, a STRICT view whose source was dropped and created again") {
    sql("CREATE TABLE scc_i_src (k STRING, v INT) USING DELTA")
    sql("INSERT INTO scc_i_src VALUES ('a', 1), ('a', 2), ('b', 3)")
    val views = Seq(
      (
        "scc_i",
        "SELECT k, SUM(v) AS s, COUNT(*) AS n FROM scc_i_src GROUP BY k",
        "scc_i_r",
        "SELECT k, s FROM scc_i WHERE n > 0"
      )
    )
    restateAndRefresh(views)
    sql("DROP TABLE scc_i_src")
    sql("CREATE TABLE scc_i_src (k STRING, v INT) USING DELTA")
    sql("INSERT INTO scc_i_src VALUES ('a', 5), ('c', 6)")
    intercept[Exception](refresh("scc_i")).getMessage should include("source_identity_changed")
    restateAndRefresh(views)
    rebuilds("scc_i") should have size 1
    val (reason, policy, rebaselined) = rebuilt("scc_i")
    (reason, policy) shouldBe (("cdf_rebaseline", strict))
    rebaselined should include("=source_identity_changed")
    incrementally(views, "INSERT INTO scc_i_src VALUES ('b', 7)")
  }

  it("rebuilds once, at CREATE IF NOT EXISTS, a STRICT view whose source lost change rows it had not read") {
    sql("CREATE TABLE scc_h_src (id INT, g STRING, v INT) USING DELTA")
    sql(s"INSERT INTO scc_h_src VALUES ${(1 to 20).map(i => s"($i, '${"abc".charAt(i % 3)}', $i)").mkString(", ")}")
    val views = Seq(
      (
        "scc_h",
        "SELECT g, COUNT(*) AS n, SUM(v) AS s FROM scc_h_src GROUP BY g",
        "scc_h_r",
        "SELECT g, s FROM scc_h WHERE n > 0"
      )
    )
    restateAndRefresh(views)
    sql("UPDATE scc_h_src SET v = v + 1 WHERE id IN (3, 7)")
    sql("DELETE FROM scc_h_src WHERE id IN (4, 9)")
    sql("OPTIMIZE scc_h_src")
    ageCommits("scc_h_src")
    sql("VACUUM scc_h_src RETAIN 0 HOURS")
    intercept[Exception](refresh("scc_h")).getMessage should include("cdf_change_data_unavailable")
    restateAndRefresh(views)
    rebuilds("scc_h") should have size 1
    val (reason, policy, rebaselined) = rebuilt("scc_h")
    (reason, policy) shouldBe (("cdf_rebaseline", strict))
    rebaselined should include("=cdf_change_data_unavailable")
    incrementally(views, "INSERT INTO scc_h_src VALUES (21, 'a', 21)")
  }

  it("rebuilds a STRICT view whose source was overwritten, and leaves one replaced in place incremental") {
    Seq("scc_o_src", "scc_p_src").foreach { src =>
      sql(s"CREATE TABLE $src (k STRING, v INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES ('a', 1), ('a', 2), ('b', 3)")
    }
    def summed(code: String) = (
      s"scc_$code",
      s"SELECT k, SUM(v) AS s, COUNT(*) AS n FROM scc_${code}_src GROUP BY k",
      s"scc_${code}_r",
      s"SELECT k, s FROM scc_$code WHERE n > 0"
    )
    val (overwritten, replaced) = (summed("o"), summed("p"))
    restateAndRefresh(Seq(overwritten, replaced))
    sql("INSERT OVERWRITE TABLE scc_o_src VALUES ('a', 4), ('c', 5)")
    // As a DataFrame overwrite with overwriteSchema records it: CREATE OR REPLACE TABLE AS SELECT, keeping its table ID.
    spark
      .sql("SELECT * FROM VALUES ('a', 4), ('c', 5) AS t(k, v)")
      .write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
      .saveAsTable("scc_p_src")
    val kept = backingVersion("scc_p")
    restateAndRefresh(Seq(overwritten, replaced))
    val (reason, policy, rebaselined) = rebuilt("scc_o")
    (reason, policy) shouldBe (("cdf_rebaseline", strict))
    rebaselined should include("=source_replaced")
    // A refresh reads the replacement in place as the difference of its rows (#477), so no restatement rebuilds it.
    rebuilds("scc_p") shouldBe empty
    backingVersion("scc_p") should be > kept
    incrementally(Seq(overwritten), "INSERT INTO scc_o_src VALUES ('b', 6)")
    incrementally(Seq(replaced), "INSERT INTO scc_p_src VALUES ('b', 6)")
  }

  it("leaves a STRICT view over a seed it reads from its log incremental at a new application's restatement") {
    // A seed outside OpenIVM has no change data feed. A ranked dimension over it and a view, which relation-local
    // inputs cannot serve, reads it from its Delta log (LogInputs).
    spark.sql(
      "CREATE TABLE scc_l_seed (k STRING, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false')"
    )
    spark.sql("INSERT INTO scc_l_seed VALUES ('a', 1), ('a', 2), ('b', 3)")
    sql("CREATE TABLE scc_l_events (k STRING, e STRING) USING DELTA")
    sql("INSERT INTO scc_l_events VALUES ('a', 'x'), ('c', 'y')")
    cine("scc_l_counts", "SELECT k, COUNT(*) AS n FROM scc_l_events GROUP BY k")
    val query =
      "WITH j AS (SELECT s.k, s.v, COALESCE(c.n, 0) AS n FROM scc_l_seed s LEFT JOIN scc_l_counts c ON s.k = c.k) " +
        "SELECT CAST(ROW_NUMBER() OVER (ORDER BY k, STRUCT(*)) AS INT) AS key, k, v, n FROM j"
    val views = Seq(("scc_l", query, "scc_l_r", "SELECT key, k FROM scc_l WHERE n >= 0"))
    restateAndRefresh(views)
    LogInputs.recorded(meta("scc_l").properties).map(_.split('.').last) shouldBe Seq("scc_l_seed")
    meta("scc_l").properties.contains(DeltaSourcePolicy.Property) shouldBe false
    // dbt reloads the seed in place on every run: every row deleted, then the same rows appended.
    spark.sql("DELETE FROM scc_l_seed")
    spark.sql("INSERT INTO scc_l_seed VALUES ('a', 1), ('a', 2), ('b', 3)")
    // A new application has marked none of its views' log inputs when dbt restates the view first.
    LogInputs.forgetForTesting()
    val kept = backingVersion("scc_l")
    cine("scc_l", query)
    backingVersion("scc_l") shouldBe kept
    refresh("scc_l")
    rebuilds("scc_l") shouldBe empty
    assertMvCorrect("scc_l", query)
    LogInputs.forgetForTesting()
    incrementally(views, "INSERT INTO scc_l_seed VALUES ('c', 4)")
  }

  it("leaves a changed definition to its normal path, and a STRICT REFRESH never recomputes on its own") {
    sql("CREATE TABLE scc_c_bronze (k STRING, v INT) USING DELTA")
    sql("INSERT INTO scc_c_bronze VALUES ('a', 1), ('b', 2)")
    val query = "SELECT k, MAX(v) AS v FROM scc_c_bronze GROUP BY k"
    cine("scc_c", query)
    refresh("scc_c")
    rewrite("scc_c_bronze", "v" -> LongType)
    val kept = backingVersion("scc_c")
    cine("scc_c", query.replace("MAX(v)", "MIN(v)"), digest = "fedcba9876543210fedcba9876543210")
    backingVersion("scc_c") shouldBe kept
    Seq(1, 2).foreach { _ =>
      intercept[AnalysisException](refresh("scc_c")).getMessage should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
    }
    backingVersion("scc_c") shouldBe kept
    rebuilds("scc_c") shouldBe empty
  }

  it("leaves Delta subscriptions their typed snapshot-resume remedy, and CREATE IF NOT EXISTS writes nothing") {
    sql("CREATE TABLE scc_s_bronze (k STRING, v INT, o STRING) USING DELTA")
    sql("INSERT INTO scc_s_bronze VALUES ('a', 1, 'x'), ('b', 2, 'y')")
    sql("CREATE TABLE scc_s_lkp (o STRING, tag STRING) USING DELTA")
    sql("INSERT INTO scc_s_lkp VALUES ('x', 'X'), ('y', 'Y')")
    val query = "SELECT b.k, b.v, l.tag FROM scc_s_bronze b LEFT JOIN (SELECT o, max(tag) AS tag FROM scc_s_lkp " +
      "WITH ('changeFeedMode' = 'cdf', 'skipChangeCommits' = 'false') GROUP BY o) l ON b.o = l.o"
    val views = Seq(strict -> "scc_s", "AUTO" -> "scc_s_auto")
    views.foreach { case (policy, view) => cine(view, query, policy) }
    rewrite("scc_s_bronze", "v" -> LongType)
    views.foreach { case (policy, view) =>
      withClue(s"$view: ") {
        val kept = backingVersion(view)
        intercept[DeltaSourceChanges.ReadContractChange](cine(view, query, policy)).getMessage should
          include(s"ALTER MATERIALIZED VIEW $view RESUME INPUTS FROM CURRENT SNAPSHOT")
        val refused = intercept[AnalysisException](refresh(view)).getMessage
        refused should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
        refused should include("RESUME INPUTS FROM CURRENT SNAPSHOT")
        intercept[AnalysisException](sql(s"REFRESH MATERIALIZED VIEW $view FULL").collect()).getMessage should
          include("MATERIALIZED_VIEW_SUBSCRIPTION_CHANGE_REFUSED")
        backingVersion(view) shouldBe kept
        rebuilds(view) shouldBe empty
      }
    }
  }
}
