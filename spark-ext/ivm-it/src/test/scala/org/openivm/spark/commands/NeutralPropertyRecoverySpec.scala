package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaCommitClassifier,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  RetainedDeltaRows
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A commit that changes only read-neutral properties of a view's own table, as Fabric's separate V-Order setting
  * does, keeps every row. It wedged a refresh of a view over a skip-listed input that stopped on either side of its
  * Delta write (#726): the stopped cut was neither recollected nor published. Each retry now recovers exactly, and a
  * change that proof cannot accept still refuses.
  */
class NeutralPropertyRecoverySpec extends IvmParitySpecBase("neutral-property-recovery") with CdfMode {
  // Fabric's Delta knows the properties it sets; open-source Delta accepts them only as arbitrary properties.
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaAutoCompactKey                           -> "false",
    "spark.databricks.delta.allowArbitraryProperties.enabled" -> "true"
  )

  private val VOrder   = "'delta.parquet.vorder.enabled'='true'"
  private val FileSize = "'delta.targetFileSize'='134217728'"
  private val Policies = Seq("AUTO", "INCREMENTAL STRICT")

  private final class Input(label: String, policy: String) {
    val src = s"nprs_${label}_src"
    val mv  = s"nprs_${label}_mv"
    private val create =
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $mv REFRESH POLICY $policy AS SELECT id FROM $src " +
        "WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')"
    spark.sql(s"CREATE TABLE $src (id INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql(s"INSERT INTO $src VALUES (1)")
    sql(create)
    sql(s"INSERT INTO $src VALUES (2)")
    refreshMv(mv)
    sql(s"INSERT INTO $src VALUES (3),(3)")

    def meta: MvMetadata        = MvCatalog.lookup(spark, TableIdentifier(mv)).get
    def log: DeltaLog           = DeltaLog.forTable(spark, meta.location)
    def pending: Option[String] = RetainedDeltaRows.pending(spark, mv)

    def set(properties: String): Unit =
      spark.sql(s"ALTER TABLE delta.`${meta.location}` SET TBLPROPERTIES ($properties)").collect()

    // Fabric records V-Order in a commit of its own, of the table's metadata alone, under its own operation name.
    def autoSetVOrder(): Unit = {
      val snapshot = log.update()
      val info =
        s"""{"commitInfo":{"timestamp":${System.currentTimeMillis()},"operation":"AUTOSET VORDER TBLPROPERTY",""" +
          s""""operationParameters":{},"readVersion":${snapshot.version},"isBlindAppend":true}}"""
      val metadata = snapshot.metadata.copy(configuration =
        snapshot.metadata.configuration.updated("delta.parquet.vorder.enabled", "true")
      )
      val path = new Path(log.logPath, f"${snapshot.version + 1L}%020d.json")
      log.store.write(path, Iterator(info, metadata.json), false, log.newDeltaHadoopConf())
      log.update().version shouldBe snapshot.version + 1L
    }

    // Stops planning the Delta write once its transaction is installed: a prepared cut without a target commit.
    def interruptWrite(): Unit = {
      val before = mvDataVersion(mv)
      val saved  = spark.experimental.extraOptimizations
      spark.experimental.extraOptimizations = saved :+ new Rule[LogicalPlan] {
        override def apply(plan: LogicalPlan): LogicalPlan = {
          if (SparkSession.active.conf.getOption("spark.databricks.delta.write.txnAppId").nonEmpty)
            throw new IllegalStateException("interrupted before Delta commit")
          plan
        }
      }
      try intercept[IllegalStateException](refreshMv(mv)).getMessage should include("interrupted before Delta commit")
      finally spark.experimental.extraOptimizations = saved
      mvDataVersion(mv) shouldBe before
      pending should not be empty
    }

    // Stops the refresh just after its Delta write, before it publishes the cut that write recorded.
    def stopAfterWrite(): Unit = {
      val (before, recorded) = (mvDataVersion(mv), meta.lastVersion)
      intercept[IllegalStateException] {
        CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("stopped after write")) {
          refreshMv(mv)
        }
      }.getMessage should include("stopped after write")
      mvDataVersion(mv) should be > before
      meta.lastVersion shouldBe recorded
      pending should not be empty
    }

    def restate(): Unit = sql(create).collect()

    // The view holds exactly its definition's rows at its input's head, which its cursors and state record.
    def exact(): Unit = {
      val source = meta.sourceTables.head
      val latest = DeltaCommitClassifier.latestVersion(spark, source)
      meta.lastVersion shouldBe mvDataVersion(mv)
      meta.changeWatermarks(source) shouldBe ChangeWatermark.DeltaVersion(latest)
      CdfWatermarkCatalog.get(spark, mv, source) shouldBe Some(latest)
      pending shouldBe None
      assertMvCorrect(mv, s"SELECT id FROM $src")
    }

    // A later append applies on top, still exactly.
    def continues(n: Int): Unit = {
      sql(s"INSERT INTO $src VALUES ($n),(NULL)")
      refreshMv(mv)
      exact()
    }
  }

  it("recollects a stopped, unwritten cut across a separate V-Order setting on the view's own table") {
    Policies.zipWithIndex.foreach { case (policy, i) =>
      withClue(policy) {
        val input = new Input(s"unwritten_$i", policy)
        input.interruptWrite()
        input.set(VOrder)
        val maintained = mvDataVersion(input.mv)
        input.restate()
        refreshMv(input.mv)
        // It collected again from the committed cursor and wrote that cut: maintenance never publishes a stopped cut.
        mvDataVersion(input.mv) should be > maintained
        input.exact()
        input.continues(4)
      }
    }
  }

  it("publishes a written cut once across a separate file-size setting on the view's own table") {
    Policies.zipWithIndex.foreach { case (policy, i) =>
      withClue(policy) {
        val input = new Input(s"written_$i", policy)
        input.stopAfterWrite()
        input.set(FileSize)
        val maintained = mvDataVersion(input.mv)
        input.restate()
        refreshMv(input.mv)
        // Its own write holds the rows already: the retry publishes it without writing them again.
        mvDataVersion(input.mv) shouldBe maintained
        input.exact()
        input.continues(4)
      }
    }
  }

  it("publishes a written cut once across Fabric's separate AUTOSET VORDER TBLPROPERTY commit") {
    Policies.zipWithIndex.foreach { case (policy, i) =>
      withClue(policy) {
        val input = new Input(s"autoset_$i", policy)
        input.stopAfterWrite()
        input.autoSetVOrder()
        val maintained = mvDataVersion(input.mv)
        refreshMv(input.mv)
        mvDataVersion(input.mv) shouldBe maintained
        input.exact()
        input.continues(4)
      }
    }
  }

  it("proves the refresh's own write when a V-Order setting commits between that write and its finalization") {
    Policies.zipWithIndex.foreach { case (policy, i) =>
      withClue(policy) {
        val input = new Input(s"finalize_$i", policy)
        CommandConcurrencyInjection.withBeforeRefreshFinalize(input.set(VOrder))(refreshMv(input.mv))
        input.exact()
        input.continues(4)
      }
    }
  }

  it("recovers a stopped, written cut of a refresh after a V-Order setting that followed the view's last refresh") {
    Policies.zipWithIndex.foreach { case (policy, i) =>
      withClue(policy) {
        val input = new Input(s"after_$i", policy)
        refreshMv(input.mv)
        input.exact()
        input.set(VOrder)
        sql(s"INSERT INTO ${input.src} VALUES (4),(4)")
        input.stopAfterWrite()
        refreshMv(input.mv)
        input.exact()
        input.continues(5)
      }
    }
  }

  it("still refuses a stopped cut across a property no classifier knows, column mapping or type widening") {
    Seq(
      "unknown"  -> "'delta.unclassified.setting'='true'",
      "mapping"  -> "'delta.columnMapping.mode'='name'",
      "widening" -> "'delta.enableTypeWidening'='true'"
    ).foreach { case (label, properties) =>
      withClue(label) {
        val input = new Input(s"refused_$label", "AUTO")
        input.stopAfterWrite()
        val (recorded, intent, live) = (input.meta, input.pending, mvDataVersion(input.mv))
        input.set(properties)
        intercept[IllegalArgumentException](refreshMv(input.mv)).getMessage should include(
          "Unproven Delta input publication"
        )
        input.meta shouldBe recorded
        input.pending shouldBe intent
        mvDataVersion(input.mv) shouldBe live + 1L
      }
    }
  }
}
