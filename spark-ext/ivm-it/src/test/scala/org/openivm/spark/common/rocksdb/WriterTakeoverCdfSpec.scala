package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, OptimisticTransaction, TransactionExecutionObserver}
import org.apache.spark.sql.delta.actions.Action
import org.openivm.spark.analyzer.DeltaWriteTransactions
import org.openivm.spark.commands.CommandConcurrencyInjection
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.nio.file.Path
import java.time.{LocalTime, ZoneOffset}
import java.util.ConcurrentModificationException

/** A driver whose writer lease another driver took over must not change a view any more, also where the new holder
  * found nothing to do for it (#844).
  */
class WriterTakeoverCdfSpec extends IvmParitySpecBase("writer-takeover") with CdfMode {
  private final class Stop extends RuntimeException

  private def root: Path = new File(warehouseDir, "takeover-root").getAbsoluteFile.toPath

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                          -> root.toUri.toString,
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    "spark.openivm.refresh.appendOnlyProjection.enabled" -> "true",
    // The current day has at least twelve hours left.
    "spark.sql.session.timeZone" -> (if (LocalTime.now(ZoneOffset.UTC).getHour < 12) "UTC" else "Etc/GMT+12")
  )

  private def loseDriver(): Unit = StateSyncWriterLeaseSpec.loseDriver(root)

  private def create(view: String, query: String => String, options: String = ""): String = {
    sql(s"CREATE TABLE ${view}_src (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO ${view}_src VALUES (1, 10), (2, 20)")
    val body = query(s"${view}_src")
    sql(s"CREATE MATERIALIZED VIEW $view $options REFRESH POLICY INCREMENTAL STRICT AS $body").collect()
    body
  }

  private def log(location: String): DeltaLog = DeltaLog.forTable(spark, new HadoopPath(location))

  private def recorded(view: String): Long = MvCatalog.lookup(spark, TableIdentifier(view)).get.lastVersion

  private def changes(view: String, from: Long): Seq[Row] = spark.read
    .format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion", from)
    .load(mvDataLocation(view))
    .groupBy("_change_type")
    .count()
    .collect()
    .toSeq

  private def refusal(statement: => Any): StateSyncWriterException = {
    val failure = intercept[Exception](statement)
    Iterator
      .iterate[Throwable](failure)(_.getCause)
      .takeWhile(_ != null)
      .collectFirst { case refused: StateSyncWriterException => refused }
      .getOrElse(fail("expected a writer lease refusal", failure))
  }

  // Writes of `rows` that a stopped driver has open on `target`: an append, which reads nothing, and an overwrite.
  private def openWrites(target: DeltaLog, rows: String): Seq[() => Long] = Seq(false, true).map { overwrite =>
    val txn                  = target.startTransaction(None, None)
    val removed: Seq[Action] = if (overwrite) txn.filterFiles().map(_.remove) else Nil
    val actions              = removed ++ txn.writeFiles(sql(rows))
    () => txn.commit(actions, DeltaOperations.ManualUpdate)
  }

  private def observing(atStart: => Unit, atCommit: => Unit)(body: => Unit): Unit =
    TransactionExecutionObserver.withObserver(new TransactionExecutionObserver {
      def startingTransaction(f: => OptimisticTransaction): OptimisticTransaction = { atStart; f }
      def preparingCommit[T](f: => T): T                                          = f
      def beginDoCommit(): Unit                                                   = atCommit
      def beginBackfill(): Unit                                                   = ()
      def beginPostCommit(): Unit                                                 = ()
      def transactionCommitted(): Unit                                            = ()
      def transactionAborted(): Unit                                              = ()
      def createChild(): TransactionExecutionObserver                             = this
    })(body)

  it("fails the writes a lost driver left open once a refresh found nothing to do, and adds no commit otherwise") {
    val body   = create("wt_open", src => s"SELECT k, v FROM $src")
    val target = log(mvDataLocation("wt_open"))
    val before = mvDataVersion("wt_open")
    refreshMv("wt_open")
    mvDataVersion("wt_open") shouldBe before

    val open = openWrites(target, "SELECT 9 AS k, 90 AS v")
    loseDriver()
    refreshMv("wt_open")
    open.foreach(commit => intercept[ConcurrentModificationException](commit()))
    assertMvCorrect("wt_open", body)
    refreshMv("wt_open")
    mvDataVersion("wt_open") shouldBe before + 1L
    recorded("wt_open") shouldBe before + 1L
    changes("wt_open", before + 1L) shouldBe empty
  }

  it("still appends to a view filtered by the current day after a takeover") {
    val today = "DATE_FORMAT(CURRENT_DATE(), 'yyyyMMdd')"
    val body  = s"SELECT k FROM wt_day_src WHERE day >= $today"
    sql("CREATE TABLE wt_day_src (k INT, day STRING) USING DELTA")
    sql(s"INSERT INTO wt_day_src VALUES (1, $today)")
    sql(s"CREATE MATERIALIZED VIEW wt_day REFRESH POLICY AUTO AS $body").collect()
    val before = mvDataVersion("wt_day")
    sql(s"INSERT INTO wt_day_src VALUES (2, $today)")
    loseDriver()
    refreshMv("wt_day")
    changes("wt_day", before + 1L) shouldBe Seq(Row("insert", 1L))
    assertMvCorrect("wt_day", body)
  }

  it("fences each view once, also under a later holder, and none created after the takeover") {
    val views = Seq("wt_first", "wt_second")
    views.foreach(create(_, src => s"SELECT k, v FROM $src"))
    def versions: Seq[Long]                    = (views :+ "wt_later").map(mvDataVersion)
    def refreshed(all: Seq[String]): Seq[Long] = { all.foreach(refreshMv); versions }
    loseDriver()
    refreshMv("wt_first")
    create("wt_later", src => s"SELECT k, v FROM $src")
    val Seq(first, second, later) = versions

    OpenIvmStateSync.releaseWriterLeases(None)
    refreshed(views :+ "wt_later") shouldBe Seq(first, second + 1L, later)
    OpenIvmStateSync.releaseWriterLeases(None)
    refreshed(views :+ "wt_later") shouldBe Seq(first, second + 1L, later)
  }

  it("counts a release while a command still writes as a takeover") {
    val body   = create("wt_ended", src => s"SELECT k, v FROM $src")
    val before = mvDataVersion("wt_ended")
    sql("INSERT INTO wt_ended_src VALUES (3, 30)")
    val refused = refusal {
      CommandConcurrencyInjection.withBeforeRefreshApply(OpenIvmStateSync.releaseWriterLeases(None))(
        refreshMv("wt_ended")
      )
    }
    refused.errorClass shouldBe StateSyncWriterException.LeaseLost
    mvDataVersion("wt_ended") shouldBe before
    sql("DELETE FROM wt_ended_src WHERE k = 3")
    refreshMv("wt_ended")
    mvDataVersion("wt_ended") shouldBe before + 1L
    assertMvCorrect("wt_ended", body)
  }

  it("refuses a write that a driver opens after another one took its lease over") {
    create("wt_late", src => s"SELECT k, SUM(v) AS total FROM $src GROUP BY k")
    val before    = mvDataVersion("wt_late")
    val rows      = spark.table("wt_late").collect().toSet
    val later     = () => System.currentTimeMillis() + 3600000L
    val successor = StateSyncWriterLeaseSpec.lease(root, "successor", 60000L, later)
    sql("INSERT INTO wt_late_src VALUES (1, 5)")
    try {
      val refused = refusal {
        observing(
          if (!successor.held) {
            OpenIvmStateSync.setWriterLeaseClockForTesting(later)
            successor.acquire(None)
          },
          ()
        )(refreshMv("wt_late"))
      }
      refused.errorClass shouldBe StateSyncWriterException.LeaseLost
      refused.holder.map(_.applicationId) shouldBe Some("successor")
      refused.getMessage should include("Nothing was written.")
      mvDataVersion("wt_late") shouldBe before
      spark.table("wt_late").collect().toSet shouldBe rows
    } finally {
      successor.release()
      OpenIvmStateSync.setWriterLeaseClockForTesting(null)
    }
  }

  it("keeps a property another writer sets while the takeover commits") {
    val body     = create("wt_property", src => s"SELECT k, v FROM $src")
    val location = mvDataLocation("wt_property")
    val before   = mvDataVersion("wt_property")
    var raced    = false
    loseDriver()
    observing(
      (),
      if (!raced) {
        raced = true
        DeltaWriteTransactions.asAnotherWriter {
          spark
            .newSession()
            .sql(s"ALTER TABLE delta.`$location` SET TBLPROPERTIES ('delta.logRetentionDuration'='interval 31 days')")
            .collect()
        }
      }
    )(refreshMv("wt_property"))
    raced shouldBe true
    mvDataVersion("wt_property") shouldBe before + 2L
    val kept = log(location).update().metadata.configuration
    kept.get("delta.logRetentionDuration") shouldBe Some("interval 31 days")
    kept should contain key "ivm.writer.takeover"
    sql("INSERT INTO wt_property_src VALUES (3, 30)")
    refreshMv("wt_property")
    assertMvCorrect("wt_property", body)
  }

  it("publishes the finished write of a lost driver that landed before the takeover") {
    val body   = create("wt_landed", src => s"SELECT k, v FROM $src")
    val before = mvDataVersion("wt_landed")
    sql("INSERT INTO wt_landed_src VALUES (3, 30)")
    intercept[Stop](CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new Stop)(refreshMv("wt_landed")))
    mvDataVersion("wt_landed") shouldBe before + 1L
    recorded("wt_landed") shouldBe before
    loseDriver()
    refreshMv("wt_landed")
    mvDataVersion("wt_landed") shouldBe before + 2L
    recorded("wt_landed") shouldBe before + 2L
    assertMvCorrect("wt_landed", body)
  }

  it("fences the published table of a view that a refresh after the takeover found unchanged") {
    val body = create("wt_pub", src => s"SELECT k, v FROM $src", "TBLPROPERTIES ('openivm.publish.table'='wt_pub_out')")
    val open = openWrites(DeltaTableVersion.registeredDeltaLogOption(spark, "wt_pub_out").get, "SELECT 9 AS k, 90 AS v")
    loseDriver()
    refreshMv("wt_pub")
    open.foreach(commit => intercept[ConcurrentModificationException](commit()))
    assertMvCorrect("wt_pub_out", body)
  }
}
