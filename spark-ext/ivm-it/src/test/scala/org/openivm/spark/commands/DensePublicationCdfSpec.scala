package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.delta.{DeltaOperations, Snapshot}
import org.apache.spark.sql.delta.actions.{AddCDCFile, RemoveFile}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.execution.SparkPlanInfo
import org.apache.spark.sql.execution.ui.{SparkListenerSQLAdaptiveExecutionUpdate, SparkListenerSQLExecutionStart}
import org.apache.spark.sql.functions.max
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable

class DensePublicationCdfSpec extends IvmParitySpecBase("dense-publication") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.databricks.delta.stats.collect"                   -> "true",
    DeltaSQLConf.DELETION_VECTORS_USE_METADATA_ROW_INDEX.key -> "true",
    DeltaSQLConf.MERGE_USE_PERSISTENT_DELETION_VECTORS.key   -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                     -> "false"
  )

  private def head(table: String): Snapshot =
    DeltaTableVersion.registeredDeltaLogOption(spark, table).get.update()

  it("sizes the publication writer shuffle from its input without changing the caller settings") {
    val initial = "spark.sql.adaptive.coalescePartitions.initialPartitionNum"
    val saved   = spark.conf.getOption(initial)
    MvCommandHelper.withSessionConf(
      spark,
      Map(
        "spark.sql.shuffle.partitions"                  -> "2",
        "spark.sql.adaptive.enabled"                    -> "true",
        "spark.sql.adaptive.coalescePartitions.enabled" -> "true",
        ShuffleSizing.PartitionBytesKey                 -> "1024"
      )
    ) {
      sql(
        "CREATE TABLE pubshuffle_input USING DELTA AS " +
          "SELECT id % 10000 AS publisher_key, sha2(CAST(id AS STRING),256) AS payload FROM range(30000)"
      )
      sql("CREATE TABLE pubshuffle_output (publisher_key BIGINT, payload STRING) USING DELTA")
      val rows  = spark.table("pubshuffle_input").groupBy("publisher_key").agg(max("payload").as("payload"))
      val parts = mutable.ArrayBuffer.empty[Int]
      val hash  = """hashpartitioning\(publisher_key#.*,\s*(\d+)\)""".r
      def visit(plan: SparkPlanInfo): Unit = {
        hash.findAllMatchIn(plan.simpleString).foreach(m => parts += m.group(1).toInt)
        plan.children.foreach(visit)
      }
      val listener = new SparkListener {
        override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
          case e: SparkListenerSQLExecutionStart          => visit(e.sparkPlanInfo)
          case e: SparkListenerSQLAdaptiveExecutionUpdate => visit(e.sparkPlanInfo)
          case _                                          =>
        }
      }
      val sc = spark.sparkContext
      OpenIvmCostCountBus.drain(sc)
      sc.addSparkListener(listener)
      try {
        head("pubshuffle_output").deltaLog.withNewTransaction(None) { txn =>
          txn.commit(PublishedTable.write(txn, rows), DeltaOperations.Write(SaveMode.Append, Some(Nil)))
        }
        OpenIvmCostCountBus.drain(sc)
      } finally sc.removeSparkListener(listener)
      withClue(s"publication shuffle partitions: $parts") {
        parts should not be empty
        parts.max should be > 2
      }
      spark.conf.getOption(initial) shouldBe saved
      spark.conf.get("spark.sql.shuffle.partitions") shouldBe "2"
      assertMvCorrect(
        "pubshuffle_output",
        "SELECT publisher_key,max(payload) AS payload FROM pubshuffle_input GROUP BY publisher_key"
      )
    }
    spark.conf.getOption(initial) shouldBe saved
  }

  it("replaces a dense publication once, preserving sparse changes, duplicate CDF and incremental readers") {
    val source   = "densepub_src"
    val view     = "densepub_mv"
    val out      = "densepub_copy"
    val consumer = "densepub_reader"
    val query    = s"SELECT k,v FROM $source"
    sql(
      s"CREATE TABLE $source USING DELTA AS " +
        "SELECT CAST(id AS INT) AS id, CAST(id % 50 AS INT) AS k, 0 AS v FROM range(0,100,1,1)"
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
