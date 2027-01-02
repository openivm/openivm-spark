package org.openivm.spark.commands

import java.time.Instant

import io.delta.storage.LocalLogStore
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.actions.{Action, AddFile, CommitInfo, Metadata, Protocol, RemoveFile}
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

/** OSS Delta does not choose an adaptive size. Add its metadata action to the actual window writer's commit. */
class AdaptiveOverwriteLogStore(conf: Configuration) extends LocalLogStore(conf) {
  override def write(
      path: Path,
      actions: java.util.Iterator[String],
      overwrite: java.lang.Boolean,
      hadoopConf: Configuration
  ): Unit = {
    val amended =
      AdaptiveOverwriteLogStore.next.filter(_._1 == path.getParent.toUri.getPath).fold(actions) { case (_, metadata) =>
        val lines = new java.util.ArrayList[String]()
        actions.forEachRemaining((line: String) => { lines.add(line); () })
        if (
          !lines.isEmpty && (Action.fromJson(lines.get(0)) match {
            case info: CommitInfo =>
              info.operation == "WRITE" &&
              info.userMetadata.exists(t => DeltaCommitClassifier.marker(t) == DeltaCommitClassifier.WindowCdfCommit)
            case _ => false
          })
        ) lines.add(metadata.json)
        lines.iterator()
      }
    super.write(path, amended, overwrite, hadoopConf)
  }
}

private[commands] object AdaptiveOverwriteLogStore {
  @volatile var next: Option[(String, Metadata)] = None
}

class AdaptiveOverwriteCdfSpec extends IvmParitySpecBase("adaptive-overwrite") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey          -> "false",
    FeatureGate.StrictRepairEnabledKey            -> "false",
    FeatureGate.WindowSinglePassReplaceEnabledKey -> "true",
    FeatureGate.GroupedWindowStateEnabledKey      -> "false",
    "spark.delta.logStore.file.impl"              -> classOf[AdaptiveOverwriteLogStore].getName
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

  it("reads new and raised adaptive sizes in an upstream window overwrite from window and clocked STRICT readers") {
    EvaluationClock.withFixedClock(Instant.parse("2026-03-10T10:30:00Z")) {
      val src = "aow_sales"
      val up  = "aow_rank"
      val rank = s"SELECT d,total,DENSE_RANK() OVER (ORDER BY total DESC) AS r FROM " +
        s"(SELECT d,SUM(v) AS total FROM $src GROUP BY d) t"
      sql(s"CREATE TABLE $src (d DATE, v INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (DATE '2026-03-09',10),(DATE '2026-03-09',10),(DATE '2026-03-10',30)")
      sql(s"CREATE MATERIALIZED VIEW $up AS $rank")
      val readers = Seq(
        "aow_window" -> s"SELECT d,r,SUM(total) OVER (PARTITION BY d) AS total FROM $up",
        "aow_clock" -> s"SELECT d,count(*) AS n,sum(total) AS total FROM $up WHERE d >= date_sub(current_date(),7) GROUP BY d"
      )
      readers.foreach { case (name, query) => publish(name, query) }
      val parent = DeltaLog.forTable(spark, mvDataLocation(up))
      parent.update().metadata.configuration should not contain key(adaptive)
      Seq("128m", "256m").foreach { size =>
        sql(s"INSERT INTO $src VALUES (DATE '2026-03-09',13),(DATE '2026-03-09',13)")
        val before   = parent.update()
        val metadata = before.metadata.copy(configuration = before.metadata.configuration.updated(adaptive, size))
        AdaptiveOverwriteLogStore.next = Some(parent.logPath.toUri.getPath -> metadata)
        try refreshMv(up)
        finally AdaptiveOverwriteLogStore.next = None
        val commits = parent
          .getChanges(before.version + 1, failOnDataLoss = true)
          .filter(_._2.exists(_.isInstanceOf[Metadata]))
          .toVector
        commits.size shouldBe 1
        val actions = commits.head._2
        actions.collect { case m: Metadata => m } shouldBe Seq(metadata)
        actions.exists(_.isInstanceOf[Protocol]) shouldBe false
        actions.exists { case a: AddFile => a.dataChange; case _ => false } shouldBe true
        actions.exists { case a: RemoveFile => a.dataChange; case _ => false } shouldBe true
        val info = actions.collectFirst { case i: CommitInfo => i }.get
        info.userMetadata.map(DeltaCommitClassifier.marker) shouldBe Some(DeltaCommitClassifier.WindowCdfCommit)
        info.operationParameters("mode") should include("Overwrite")
        assertMvCorrect(up, rank)
        readers.foreach { case (name, query) =>
          guarded(name) shouldBe "incremental_executed"
          val expected = query.replace("current_date()", "DATE '2026-03-10'")
          assertMvCorrect(name, expected)
          assertMvCorrect(s"${name}_copy", expected)
        }
        DeltaCommitClassifier.classify(parent, before.version) shouldBe BatchVerdict.Mutating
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
    intercept[Exception](guarded(view))
    meta(view) shouldBe registration
    CdfWatermarkCatalog.get(spark, view, source) shouldBe cursor
    (mvDataVersion(view) -> log(s"${view}_copy").update().version) shouldBe before
    val original = "SELECT * FROM VALUES (1),(1),(2) AS t(k)"
    assertMvCorrect(view, original)
    assertMvCorrect(s"${view}_copy", original)
  }
}
