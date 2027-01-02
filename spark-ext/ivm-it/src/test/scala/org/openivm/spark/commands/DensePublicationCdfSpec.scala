package org.openivm.spark.commands

import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.delta.actions.{AddCDCFile, RemoveFile}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class DensePublicationCdfSpec extends IvmParitySpecBase("dense-publication") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.databricks.delta.stats.collect"                   -> "true",
    DeltaSQLConf.DELETION_VECTORS_USE_METADATA_ROW_INDEX.key -> "true",
    DeltaSQLConf.MERGE_USE_PERSISTENT_DELETION_VECTORS.key   -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                     -> "false"
  )

  private def head(table: String): Snapshot =
    DeltaTableVersion.registeredDeltaLogOption(spark, table).get.update()

  it("replaces a dense publication once, preserving sparse changes, duplicate CDF and incremental readers") {
    val source   = "densepub_src"
    val view     = "densepub_mv"
    val out      = "densepub_copy"
    val consumer = "densepub_reader"
    val query    = s"SELECT k,v FROM $source"
    sql(
      s"CREATE TABLE $source USING DELTA AS " +
        "SELECT CAST(id AS INT) AS id, CAST(id % 50 AS INT) AS k, 0 AS v FROM range(100)"
    )
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES (" +
        s"'openivm.publish.table'='$out','delta.enableChangeDataFeed'='true'," +
        s"'delta.enableDeletionVectors'='true') REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    val original = head(out).allFiles.collect().map(_.path).toSet
    Seq("id=99", "k<20", "k<25").foreach { predicate =>
      val before = head(out)
      sql(s"UPDATE $source SET v=v+1 WHERE $predicate")
      refreshMv(view)
      val after = head(out)
      assertMvCorrect(out, query)
      after.allFiles.collect().exists(f => original(f.path) && f.deletionVector != null) shouldBe true
      val actions = after.deltaLog.getChanges(before.version + 1L, failOnDataLoss = true).next()._2
      actions.exists(_.isInstanceOf[AddCDCFile]) shouldBe true
    }
    val before = head(out)
    val files  = before.allFiles.collect().toSeq
    files.map(_.numPhysicalRecords.get).sum should be > 120L
    files.map(_.numLogicalRecords.get).sum shouldBe 100L
    val readerQuery = s"SELECT k,sum(v) AS total FROM $out GROUP BY k"
    val hash        = "0123456789abcdef0123456789abcdef"
    sql(
      s"CREATE MATERIALIZED VIEW $consumer TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $readerQuery"
    )
    sql(s"UPDATE $source SET v=v+10 WHERE k<30")
    intercept[IllegalStateException] {
      CommandConcurrencyInjection.withPublicationPoint(committed =>
        if (!committed) throw new IllegalStateException("stop dense publication before commit")
      )(refreshMv(view))
    }.getMessage shouldBe "stop dense publication before commit"
    head(out).version shouldBe before.version
    assertMvCorrect(out, s"SELECT k,v FROM $out VERSION AS OF ${before.version}")
    refreshMv(view)
    val after = head(out)
    after.metadata.id shouldBe before.metadata.id
    after.protocol shouldBe before.protocol
    after.version shouldBe before.version + 1L
    assertMvCorrect(out, query)
    val actions = after.deltaLog.getChanges(after.version, failOnDataLoss = true).next()._2
    actions.exists(_.isInstanceOf[AddCDCFile]) shouldBe false
    actions.collect { case f: RemoveFile if f.dataChange => f.path }.toSet shouldBe files.map(_.path).toSet
    after.allFiles.collect().map(_.numPhysicalRecords.get).sum shouldBe 100L

    val changes  = sql(s"SELECT k,v,_change_type FROM table_changes('$out',${after.version},${after.version})")
    val deleted  = changes.where("_change_type='delete'").select("k", "v")
    val inserted = changes.where("_change_type='insert'").select("k", "v")
    val prior    = sql(s"SELECT k,v FROM $out VERSION AS OF ${before.version}")
    val current  = sql(query)
    deleted.exceptAll(prior).count() shouldBe 0L
    prior.exceptAll(deleted).count() shouldBe 0L
    inserted.exceptAll(current).count() shouldBe 0L
    current.exceptAll(inserted).count() shouldBe 0L
    sql(s"REFRESH MATERIALIZED VIEW $consumer EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(consumer, readerQuery)
  }
}
