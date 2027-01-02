package org.openivm.spark.commands

import java.time.Instant

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog}
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CalendarPublicationRecoverySpec extends IvmParitySpecBase("calendar-publication-recovery") with CdfMode {
  private def root = new java.io.File(warehouseDir, "calendar-root").getAbsoluteFile.toPath

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"                -> "UTC",
    "spark.openivm.delta.enableDeletionVectors" -> "true",
    FeatureGate.StateSyncUriKey                 -> root.toUri.toString,
    FeatureGate.StateSyncAsyncEnabledKey        -> "false"
  )

  for (mode <- Seq("adopt", "takeover", "foreign", "unmarked"))
    it(s"preserves raw calendar CDF across $mode recovery") {
      val src       = s"cpr_${mode}_source"
      val mv        = s"cpr_${mode}_view"
      val createAt  = Instant.parse("2026-03-08T00:00:00Z")
      val refreshAt = createAt.plusSeconds(3600)
      def query(clock: String) =
        s"SELECT d,k,id,rank() OVER(PARTITION BY d,k ORDER BY id) r FROM $src WHERE d >= date_sub($clock,7)"
      def refresh(): Unit = EvaluationClock.withFixedClock(refreshAt)(refreshMv(mv))
      def meta            = MvCatalog.lookup(spark, TableIdentifier(mv)).get
      def state = (
        meta.lastVersion,
        meta.properties(ClockedCdf.Property),
        meta.changeWatermarks,
        CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(meta.name), meta.sourceTables)
      )
      final class Stop extends RuntimeException

      sql(
        s"CREATE TABLE $src(d DATE,k INT,id INT,uid LONG) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
      )
      sql(
        s"""INSERT INTO $src SELECT date_add(DATE '2026-03-01',cast(id DIV 100 AS INT)),cast(id % 10 AS INT),
           |cast(id AS INT),id FROM range(800) UNION ALL SELECT DATE '2026-03-07',1,691,id FROM range(800,803)""".stripMargin
      )
      EvaluationClock.withFixedClock(createAt) {
        sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS ${query("current_date()")}").collect()
      }
      val base     = mvDataVersion(mv)
      val recorded = state
      sql(s"DELETE FROM $src WHERE uid IN (801,802)")
      MvCommandHelper.withSessionConf(spark, Map(RefreshCommitEvidence.UnmarkedKey -> (mode == "unmarked").toString)) {
        intercept[Stop](CommandConcurrencyInjection.withBeforeRefreshPublication(throw new Stop)(refresh()))
      }
      val published = base + 1
      mvDataVersion(mv) shouldBe published
      state shouldBe recorded
      def feed(end: Long) = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", published)
        .option("endingVersion", end)
        .load(mvDataLocation(mv))
        .selectExpr("d", "k", "id", "r", "_change_type")
      val expected = sql("SELECT DATE '2026-03-07' d,1 k,691 id,10 r,'delete' _change_type FROM range(2)")
      def exact(end: Long): Unit = {
        feed(end).exceptAll(expected).count() shouldBe 0
        expected.exceptAll(feed(end)).count() shouldBe 0
      }
      exact(published)
      if (mode == "adopt" || mode == "takeover") {
        // The new holder of the writer lease commits its takeover, which changes no row, to the view's table.
        val head = if (mode == "takeover") published + 1 else published
        if (mode == "takeover") StateSyncWriterLeaseSpec.loseDriver(root)
        intercept[Stop](CommandConcurrencyInjection.withBeforeRefreshPublication(throw new Stop)(refresh()))
        state shouldBe recorded
        mvDataVersion(mv) shouldBe head
        intercept[Stop](CommandConcurrencyInjection.withAfterRefreshCollect(throw new Stop)(refresh()))
        val acknowledged = state
        acknowledged._1 shouldBe head
        ClockedCdf.recordedInstant(meta) shouldBe Some(refreshAt)
        acknowledged._4.values.toSet shouldBe Set(org.openivm.spark.common.DeltaTableVersion.requireLatest(spark, src))
        refresh()
        state shouldBe acknowledged
        // A reader checkpointed at published has no later row change to consume.
        mvDataVersion(mv) shouldBe head
        exact(mvDataVersion(mv))
        assertMvCorrect(mv, query("DATE '2026-03-08'"))
        sql(s"INSERT INTO $src VALUES (DATE '2026-03-08',9,999,999)")
        refresh()
        mvDataVersion(mv) shouldBe head + 1
        val next = spark.read
          .format("delta")
          .option("readChangeFeed", "true")
          .option("startingVersion", head + 1)
          .load(mvDataLocation(mv))
        next.selectExpr("id", "r", "_change_type").collect().toSeq shouldBe Seq(
          org.apache.spark.sql.Row(999, 11, "insert")
        )
        assertMvCorrect(mv, query("DATE '2026-03-08'"))
      } else {
        if (mode == "foreign") sql(s"INSERT INTO delta.`${mvDataLocation(mv)}` SELECT DATE '2026-03-07',1,777,11")
        val before  = mvDataVersion(mv)
        val failure = intercept[DeltaInputRefresh.UnprovenTarget](refresh())
        failure.reason shouldBe "calendar_publication_unproven"
        state shouldBe recorded
        mvDataVersion(mv) shouldBe before
      }
    }
}
