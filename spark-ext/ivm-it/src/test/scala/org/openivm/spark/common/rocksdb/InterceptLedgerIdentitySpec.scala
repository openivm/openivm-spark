package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.streaming.Trigger
import org.openivm.spark.analyzer.SourceChangeLedger
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, SourceLedgerEntry, StagingCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}
import org.scalatest.concurrent.Eventually
import org.scalatest.time.{Seconds, Span}

import java.io.File

class InterceptLedgerIdentitySpec
    extends IvmParitySpecBase("intercept-ledger-identity")
    with InterceptMode
    with Eventually {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "published").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private def source(name: String): String = {
    sql("CREATE DATABASE IF NOT EXISTS ili_raw")
    sql("CREATE DATABASE IF NOT EXISTS ili_views")
    val table = s"ili_raw.$name"
    sql(s"CREATE TABLE $table (id INT, amount INT) USING DELTA")
    sql(s"INSERT INTO $table VALUES (1, 10), (2, 20)")
    table
  }

  private def create(view: String, body: String, policy: String = ""): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES " +
        s"('dbt.fabricspark.materialized_view.query_hash'='$hash') $policy AS $body"
    ).collect()

  private def append(table: String): Unit = {
    val path = DeltaTableVersion.requireSnapshot(spark, table).deltaLog.dataPath
    sql("SELECT 3 AS id, 30 AS amount").write.format("delta").mode("append").save(path.toString)
  }

  private def current(table: String): SourceLedgerEntry = {
    val snapshot = DeltaTableVersion.requireSnapshot(spark, table)
    SourceLedgerEntry(snapshot.metadata.id, snapshot.version)
  }

  private def verify(table: String, view: String, body: String): Unit = {
    val result =
      if (FeatureGate.stateSyncAsyncEnabled(spark)) {
        refreshMv(view)
        None
      } else Some(sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head())
    withClue(s"$table: ledger=${StagingCatalog.ledger(spark, table)}, source=${current(table)}, outcome=$result: ") {
      assertMvCorrect(view, body)
      StagingCatalog.ledger(spark, table) shouldBe Some(current(table))
      result.foreach(_.getAs[String]("outcome") shouldBe "incremental_executed")
    }
  }

  Seq(true, false).foreach { sameName =>
    it(s"captures a path append across schemas (same name: $sameName)") {
      val key   = s"ili_path_$sameName"
      val table = source(key)
      val view  = if (sameName) s"ili_views.$key" else "ili_views.ili_distinct"
      val body  = s"SELECT id, amount FROM $table"
      create(view, body)
      append(table)
      verify(table, view, body)
    }
  }

  it("captures a native streaming append to a same-named source") {
    val raw   = source("ili_stream_input")
    val table = "ili_raw.ili_stream"
    val view  = "ili_views.ili_stream"
    val body  = s"SELECT id, amount FROM $table"
    sql(s"CREATE TABLE $table (id INT, amount INT) USING DELTA")
    def ingest(): Unit = {
      val writer = spark.readStream
        .format("delta")
        .table(raw)
        .writeStream
        .format("delta")
        .option("checkpointLocation", new File(warehouseDir, "input-checkpoint").getAbsolutePath)
        .trigger(Trigger.AvailableNow())
        .toTable(table)
      try writer.awaitTermination(90000L) shouldBe true
      finally if (writer.isActive) writer.stop()
    }
    ingest()
    create(view, body)
    sql(s"INSERT INTO $raw VALUES (3, 30), (3, 30)")
    ingest()
    verify(table, view, body)
  }

  it("keeps reconciling when an unrelated view with the source name is registered later") {
    val table = source("ili_other")
    val view  = "ili_views.ili_total"
    val body  = s"SELECT COUNT(*) AS n, SUM(amount) AS total FROM $table"
    create(view, body)
    val other = source("ili_unrelated")
    create("ili_views.ili_other", s"SELECT id FROM $other")
    append(table)
    verify(table, view, body)
  }

  it("keeps a same-named STRICT aggregate incremental") {
    val table = source("ili_strict")
    val view  = "ili_views.ili_strict"
    val body  = s"SELECT COUNT(*) AS n, SUM(amount) AS total FROM $table"
    create(view, body, "REFRESH POLICY INCREMENTAL STRICT")
    append(table)
    verify(table, view, body)
  }

  it("captures an outside append followed by an intercepted write exactly once") {
    val table = source("ili_catchup")
    val view  = "ili_views.ili_catchup"
    val body  = s"SELECT id, amount FROM $table"
    create(view, body)
    append(table)
    sql(s"INSERT INTO $table VALUES (4, 40)")
    verify(table, view, body)
    refreshMv(view)
    assertMvCorrect(view, body)
  }

  it("leaves a real parent to cascade even through a differently named catalog alias") {
    val table = source("ili_parent")
    val view  = "ili_views.ili_parent"
    create(view, s"SELECT id, amount FROM $table")
    val alias = "ili_raw.ili_alias"
    sql(s"CREATE TABLE $alias USING DELTA LOCATION '${mvDataLocation(view)}'")
    SourceChangeLedger.reconcile(spark, Seq(view, alias))
    StagingCatalog.ledger(spark, alias) shouldBe empty
    StagingCatalog.ledger(spark, view) shouldBe empty
  }

  Seq(false, true).foreach { async =>
    it(s"recaptures an intercepted insert missing from the published generation (async: $async)") {
      def idle(): Unit = eventually(timeout(Span(60, Seconds))) {
        OpenIvmStateSync.allBackupStatesIdleForTesting shouldBe true
      }
      spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, async.toString)
      try {
        val table = source(s"ili_restore_$async")
        val view  = s"ili_views.ili_restore_$async"
        val body  = s"SELECT id, amount FROM $table"
        create(view, body, "REFRESH POLICY INCREMENTAL STRICT")
        idle()
        val target    = mvDataVersion(view)
        val published = current(table)
        sql(s"INSERT INTO $table VALUES (3, 30)")
        current(table).version shouldBe published.version + 1L
        StagingCatalog.ledger(spark, table) shouldBe Some(current(table))
        OpenIvmRocksDBRegistry.closeAll()
        deleteDir(new File(warehouseDir, "_openivm"))
        OpenIvmStateSync.resetForTesting()
        // The catalog lookup restores the generation; ledger() only reads the local database.
        mvDataVersion(view) shouldBe target
        StagingCatalog.ledger(spark, table) shouldBe Some(published)
        verify(table, view, body)
      } finally {
        idle()
        spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "false")
      }
    }
  }
}
