package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaCommitClassifier,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class DeltaInputAliasCutSpec extends IvmParitySpecBase("delta-input-alias-cut") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false", SourceRebinding.logStore)

  private val options = "WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')"
  private val hash    = "0123456789abcdef0123456789abcdef"
  private def guarded(mv: String) =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()

  it("reads every catalog name of one Delta table at the same captured version") {
    val shared = new File(warehouseDir, "dialias_shared").getAbsolutePath
    val staged = new File(warehouseDir, "dialias_staged").getAbsolutePath
    val mv     = "dialias_mv"
    sql(s"CREATE TABLE dialias_a (id INT, g STRING) USING DELTA LOCATION '$shared'")
    spark.sql(s"CREATE TABLE dialias_b USING DELTA LOCATION '$shared'")
    sql("INSERT INTO dialias_a VALUES (0, 'seed')")
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT id, g FROM dialias_a $options UNION ALL SELECT id, g FROM dialias_b $options"
    ).collect()
    sql("INSERT INTO dialias_a VALUES (1, 'cut')")
    val cut = DeltaCommitClassifier.latestVersion(spark, shared)
    SourceRebinding.copyTable(shared, staged)
    sql(s"INSERT INTO delta.`$staged` VALUES (2, 'late')")

    val receipt = CommandConcurrencyInjection.withBeforeRefreshCapture(
      SourceRebinding.onNextListing(shared)(SourceRebinding.publishCommit(staged, shared, cut + 1))
    )(guarded(mv))
    SourceRebinding.disarm() shouldBe true
    DeltaCommitClassifier.latestVersion(spark, shared) shouldBe cut + 1
    receipt.getAs[String]("outcome") shouldBe "incremental_executed"
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get
    meta.changeWatermarks.values.toSet shouldBe Set(ChangeWatermark.DeltaVersion(cut))
    val atCut = s"SELECT id, g FROM delta.`$shared` VERSION AS OF $cut"
    assertMvCorrect(mv, s"$atCut UNION ALL $atCut")

    guarded(mv).getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(mv, "SELECT id, g FROM dialias_a UNION ALL SELECT id, g FROM dialias_b")
  }

  for {
    order   <- Seq(Seq("a", "b"), Seq("b", "a"))
    pending <- Seq(false, true)
  } {
    val arms = if (pending) "two active arms" else "one quiet arm"
    it(s"reads clocked aliases with $arms (${order.mkString(", ")}) at one version while a commit lands") {
      val prefix = s"di_clock_${order.head}_${if (pending) 2 else 1}"
      val shared = new File(warehouseDir, s"${prefix}_shared").getAbsolutePath
      val staged = new File(warehouseDir, s"${prefix}_staged").getAbsolutePath
      val mv     = s"${prefix}_mv"
      val names  = order.map(s => s"default.${prefix}_$s")
      val query  = names.map(n => s"SELECT id FROM $n WHERE d <= current_date()").mkString(" UNION ALL ")
      sql(s"CREATE TABLE ${prefix}_a (id INT, d DATE) USING DELTA LOCATION '$shared'")
      spark.sql(s"CREATE TABLE ${prefix}_b USING DELTA LOCATION '$shared'")
      sql(s"INSERT INTO ${prefix}_a VALUES (0, DATE '2020-01-01')")
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
      def meta    = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get
      def cursors = CdfWatermarkCatalog.getAll(spark, mv, names)
      val before  = meta
      val saved   = cursors
      before.sourceTables shouldBe names
      if (pending) sql(s"INSERT INTO ${prefix}_a VALUES (1, DATE '2020-01-01')")
      val cut  = DeltaCommitClassifier.latestVersion(spark, shared)
      val late = cut + 1
      SourceRebinding.copyTable(shared, staged)
      sql(s"INSERT INTO delta.`$staged` VALUES (2, DATE '2020-01-01')")

      // The refresh looks at the shared log once after its locks, so both aliases read that look's version and the
      // commit landing after it stays pending.
      val receipt = CommandConcurrencyInjection.withBeforeRefreshApply(
        SourceRebinding.onNextListing(shared)(SourceRebinding.publishCommit(staged, shared, late))
      )(guarded(mv))
      SourceRebinding.disarm() shouldBe true
      DeltaCommitClassifier.latestVersion(spark, shared) shouldBe late
      receipt.getAs[String]("outcome") shouldBe (if (pending) "incremental_executed" else "no_pending_deltas")
      if (pending) {
        cursors shouldBe names.map(_ -> cut).toMap
        meta.changeWatermarks shouldBe names.map(_ -> ChangeWatermark.DeltaVersion(cut)).toMap
      } else {
        cursors shouldBe saved
        meta.changeWatermarks shouldBe before.changeWatermarks
      }
      val atCut = s"SELECT id FROM delta.`$shared` VERSION AS OF $cut WHERE d <= current_date()"
      assertMvCorrect(mv, s"$atCut UNION ALL $atCut")

      guarded(mv).getAs[String]("outcome") shouldBe "incremental_executed"
      cursors shouldBe names.map(_ -> late).toMap
      meta.changeWatermarks shouldBe names.map(_ -> ChangeWatermark.DeltaVersion(late)).toMap
      assertMvCorrect(mv, query)
    }
  }

  it("refuses clocked aliases with different table IDs at the same path and version") {
    val table = "di_clock_reused"
    val ddl   = s"CREATE TABLE $table (id INT) USING DELTA"
    sql(ddl)
    val original = DeltaTableVersion.requireSnapshot(spark, table)
    sql(s"DROP TABLE $table")
    DeltaLog.clearCache()
    sql(ddl)
    val replacement = DeltaTableVersion.requireSnapshot(spark, table)
    replacement.deltaLog.dataPath shouldBe original.deltaLog.dataPath
    replacement.version shouldBe original.version
    replacement.metadata.id should not be original.metadata.id
    intercept[IllegalStateException] {
      ClockedCdf.verifyCollectedAliases(Map("a" -> original, "b" -> replacement))
    }.getMessage should include("Conflicting clocked CDF snapshots")
  }
}
