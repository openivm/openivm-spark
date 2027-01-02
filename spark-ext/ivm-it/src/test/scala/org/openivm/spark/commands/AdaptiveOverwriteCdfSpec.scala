package org.openivm.spark.commands

import java.time.Instant

import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.actions.{AddCDCFile, AddFile, CommitInfo, Metadata, Protocol, RemoveFile}
import org.apache.spark.sql.functions.lit
import org.openivm.spark.common.{
  BatchVerdict,
  CdfWatermarkCatalog,
  DeltaCommitClassifier,
  DeltaSourceChanges,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class AdaptiveOverwriteCdfSpec extends IvmParitySpecBase("adaptive-overwrite") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StrictRepairEnabledKey   -> "false"
  )

  private val adaptive                     = DeltaSourceChanges.AdaptiveFileSize
  private val hash                         = "07170717071707170717071707170717"
  private def log(table: String): DeltaLog = DeltaTableVersion.registeredDeltaLogOption(spark, table).get
  private def meta(view: String)           = MvCatalog.lookupStored(spark, TableIdentifier(view)).get
  private def guarded(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
  private def publish(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('openivm.publish.table'='${view}_copy'," +
        s"'${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()

  Seq("window", "clock").foreach { shape =>
    it(s"reads a managed overwrite that sets and then raises adaptive size ($shape)") {
      EvaluationClock.withFixedClock(Instant.parse("2026-03-10T10:30:00Z")) {
        val view = s"aow_$shape"
        val src  = s"${view}_src"
        val up   = s"${view}_parent"
        sql(s"CREATE TABLE $src (d DATE, v INT) USING DELTA")
        sql(s"INSERT INTO $src VALUES (DATE '2026-03-09',10),(DATE '2026-03-09',10),(DATE '2026-03-10',30)")
        sql(s"CREATE MATERIALIZED VIEW $up AS SELECT d,v FROM $src")
        val query =
          if (shape == "window") s"SELECT d,v,SUM(v) OVER (PARTITION BY d) AS total FROM $up"
          else s"SELECT d,count(*) AS n,sum(v) AS total FROM $up WHERE d >= date_sub(current_date(),7) GROUP BY d"
        publish(view, query)
        val parent = DeltaLog.forTable(spark, mvDataLocation(up))
        parent.update().metadata.configuration should not contain key(adaptive)
        for ((size, value) <- Seq("128m" -> 21, "256m" -> 37)) {
          val txn      = parent.startTransaction(None, None)
          val before   = txn.snapshot
          val metadata = before.metadata.copy(configuration = before.metadata.configuration.updated(adaptive, size))
          txn.updateMetadata(metadata)
          val values   = s"(DATE '2026-03-09',$value),(DATE '2026-03-09',$value),(DATE '2026-03-01',8)"
          val expected = s"SELECT * FROM VALUES $values AS t(d,v)"
          val rows     = sql(expected)
          val files    = txn.filterFiles()
          val old      = parent.createDataFrame(before, files, isStreaming = false)
          val kind     = "_change_type"
          val dataAndImages = rows
            .withColumn(kind, lit(null).cast("string"))
            .unionByName(rows.withColumn(kind, lit("insert")))
            .unionByName(old.withColumn(kind, lit("delete")))
          val tag = DeltaCommitClassifier.WindowCdfCommit + ";id=1"
          val v = MvCommandHelper.withSessionConf(spark, Map(DeltaCommitClassifier.CommitUserMetadataKey -> tag)) {
            txn.commit(files.map(_.remove) ++ txn.writeFiles(dataAndImages), DeltaOperations.Write(SaveMode.Overwrite))
          }
          val actions = parent.getChanges(v, failOnDataLoss = true).next()._2
          actions.collect { case m: Metadata => m } shouldBe Seq(metadata)
          actions.exists(_.isInstanceOf[Protocol]) shouldBe false
          actions.exists(_.isInstanceOf[AddCDCFile]) shouldBe true
          actions.exists { case a: AddFile => a.dataChange; case _ => false } shouldBe true
          actions.exists { case a: RemoveFile => a.dataChange; case _ => false } shouldBe true
          val info = actions.collectFirst { case i: CommitInfo => i }.get
          info.operation shouldBe "WRITE"
          info.userMetadata shouldBe Some(tag)
          info.operationParameters("mode") should include("Overwrite")
          info.operationParameters should not contain key("predicate")
          // The upstream writer has published this version; the downstream reader still has its previous cursor.
          acknowledgeTarget(up)
          assertMvCorrect(up, expected)
          guarded(view) shouldBe "incremental_executed"
          val oracle = query.replace(up, s"($expected) input").replace("current_date()", "DATE '2026-03-10'")
          assertMvCorrect(view, oracle)
          assertMvCorrect(s"${view}_copy", oracle)
          DeltaCommitClassifier.classify(parent, before.version) shouldBe BatchVerdict.Mutating
        }
      }
    }
  }

  it("does not admit a tagged overwrite that changes CDF or advance either served table") {
    val src  = "aow_critical_src"
    val view = "aow_critical"
    sql(s"CREATE TABLE $src (k INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1),(1),(2)")
    publish(view, s"SELECT k FROM $src")
    val registration = meta(view)
    val before       = mvDataVersion(view) -> log(s"${view}_copy").update().version
    val source       = registration.sourceTables.head
    val cursor       = CdfWatermarkCatalog.get(spark, view, source)
    val input        = log(src)
    val txn          = input.startTransaction(None, None)
    txn.updateMetadata(
      txn.metadata.copy(configuration =
        txn.metadata.configuration ++
          Map(adaptive -> "128m", "delta.enableChangeDataFeed" -> "false")
      )
    )
    val v = MvCommandHelper.withSessionConf(
      spark,
      Map(DeltaCommitClassifier.CommitUserMetadataKey -> DeltaCommitClassifier.WindowCdfCommit)
    ) {
      txn.commit(PublishedTable.replace(txn, sql("SELECT 90 AS k")), DeltaOperations.Write(SaveMode.Overwrite))
    }
    DeltaCommitClassifier.classify(input, v - 1) shouldBe BatchVerdict.Replace
    intercept[IllegalStateException](guarded(view)).getMessage should include("cdf_change_data_unavailable")
    meta(view) shouldBe registration
    CdfWatermarkCatalog.get(spark, view, source) shouldBe cursor
    (mvDataVersion(view) -> log(s"${view}_copy").update().version) shouldBe before
    val original = "SELECT * FROM VALUES (1),(1),(2) AS t(k)"
    assertMvCorrect(view, original)
    assertMvCorrect(s"${view}_copy", original)
  }
}
