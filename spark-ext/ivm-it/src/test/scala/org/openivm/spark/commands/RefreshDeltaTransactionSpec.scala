package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  RetainedDeltaRows
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class RefreshDeltaTransactionSpec extends IvmParitySpecBase("refresh-delta-transaction") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val appKey     = "spark.databricks.delta.write.txnAppId"
  private val versionKey = "spark.databricks.delta.write.txnVersion"
  private val txn        = Map(appKey -> "rtxn-batch", versionKey -> "42")
  private val hash       = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  private def guarded(view: String) =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def progress(view: String) = {
    val meta     = MvCatalog.lookup(spark, TableIdentifier(view)).get
    val consumed = CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables)
    (DeltaTableVersion.requireLatest(spark, meta.location), meta.lastVersion, meta.changeWatermarks, consumed)
  }

  private def refuse(view: String, settings: Map[String, String])(refresh: => Any): Unit = {
    val before = progress(view)
    MvCommandHelper.withSessionConf(spark, settings) {
      val error = intercept[IllegalStateException](refresh)
      error.getMessage should include(appKey)
      error.getMessage should include(versionKey)
      spark.conf.getOption(appKey) shouldBe settings.get(appKey)
      spark.conf.getOption(versionKey) shouldBe settings.get(versionKey)
    }
    progress(view) shouldBe before
  }

  Seq("rocksdb", "delta").foreach { backend =>
    it(s"refuses a reused transaction across two $backend views and consumes each append once on retry") {
      MvCommandHelper.withSessionConf(spark, Map(FeatureGate.CatalogBackendKey -> backend)) {
        val source     = s"rtxn_${backend}_src"
        val projection = s"rtxn_${backend}_projection"
        val sum        = s"rtxn_${backend}_sum"
        val queries = Seq(
          projection -> s"SELECT id, k, amount FROM $source",
          sum        -> s"SELECT k, SUM(amount) AS total, COUNT(*) AS n FROM $source GROUP BY k"
        )
        sql(s"CREATE TABLE $source (id INT, k STRING, amount INT) USING DELTA")
        sql(s"INSERT INTO $source VALUES (1,'a',10),(2,'a',20)")
        queries.foreach { case (view, query) => sql(s"CREATE MATERIALIZED VIEW $view $strict AS $query") }

        def refreshBatch(): Unit = {
          refuse(projection, txn)(refreshMv(projection))
          refuse(sum, txn)(guarded(sum))
          refreshMv(projection)
          guarded(sum) shouldBe "incremental_executed"
          val version = DeltaTableVersion.requireLatest(spark, source)
          queries.foreach { case (view, query) =>
            val (live, recorded, cut, consumed) = progress(view)
            recorded shouldBe live
            cut shouldBe Map(s"default.$source" -> ChangeWatermark.DeltaVersion(version))
            consumed shouldBe Map(s"default.$source" -> version)
            guarded(view) shouldBe "no_pending_deltas"
            mvDataVersion(view) shouldBe live
            assertMvCorrect(view, query)
          }
        }

        sql(s"INSERT INTO $source VALUES (3,'b',30)")
        refreshBatch()
        sql(s"INSERT INTO $source VALUES (4,'b',50),(5,'c',60),(5,'c',60)")
        refuse(projection, txn - versionKey)(guarded(projection))
        refuse(sum, txn - appKey)(refreshMv(sum))
        refreshBatch()
      }
    }
  }

  it("refuses a caller transaction before preparing a marked input but allows the internal transaction") {
    val source = "rtxn_marked_src"
    val view   = "rtxn_marked_mv"
    val query  = s"SELECT id FROM $source"
    sql(s"CREATE TABLE $source (id INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1)")
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $query WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')")
    sql(s"INSERT INTO $source VALUES (2),(2)")
    refuse(view, txn)(guarded(view))
    RetainedDeltaRows.pending(spark, view) shouldBe None
    guarded(view) shouldBe "incremental_executed"
    val target = DeltaLog.forTable(spark, mvDataLocation(view)).update()
    target.transactions.keySet.filter(_.startsWith("openivm.inputs.")) shouldBe Set(
      s"openivm.inputs.${target.metadata.id}"
    )
    spark.conf.getOption(appKey) shouldBe None
    spark.conf.getOption(versionKey) shouldBe None
    assertMvCorrect(view, query)
  }
}
