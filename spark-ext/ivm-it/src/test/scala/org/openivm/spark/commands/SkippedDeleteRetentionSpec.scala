package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  DeltaSourcePolicy,
  FeatureGate,
  MvCatalog,
  OpenIvmInputRebaselineRequiredException,
  RefreshTypeCode
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.{OutputStream, PrintStream}
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import scala.jdk.CollectionConverters._

/** A view over skip-listed inputs keeps the rows a skipped DELETE removed after its source no longer holds them: once a
  * refresh has compensated the DELETE, the source's purge (VACUUM, after REORG ... PURGE where deletion vectors hide
  * the rows) removes nothing a later refresh reads. Runs under the engine's defaults: no retained copy of an input, and
  * retained-floor pruning on. Each input's ledger is the oracle: every row ever appended, as if the source were
  * append-only.
  */
class SkippedDeleteRetentionSpec extends IvmParitySpecBase("skipped-delete-retention") with CdfMode {
  override protected def sparkMaster: String = "local[2]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaAutoCompactKey                         -> "false",
    FeatureGate.StateSyncAsyncEnabledKey                    -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey    -> "sdr_landing",
    "spark.databricks.delta.retentionDurationCheck.enabled" -> "false",
    "spark.sql.session.timeZone"                            -> "UTC"
  )

  private val json    = new ObjectMapper()
  private val T0      = Instant.parse("2026-03-05T10:30:00Z")
  private val instant = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.sql("CREATE DATABASE IF NOT EXISTS sdr_landing")
    ()
  }

  private def hours(n: Long): Instant = T0.plusSeconds(n * 3600L)

  private def at(n: Long): String = s"TIMESTAMP '${instant.format(hours(n))}'"

  // VACUUM reports what it deleted on the console.
  private def vacuum(table: String): Unit =
    Console.withOut(new PrintStream(OutputStream.nullOutputStream())) {
      spark.sql(s"VACUUM $table RETAIN 0 HOURS").collect()
    }

  /** A skip-listed input whose deleted rows leave storage through deletion vectors (`dv`) or rewritten files, and its
    * ledger of every row ever appended to it.
    */
  private final class Feed(name: String, columns: String, dv: Boolean) {
    val input  = s"sdr_landing.$name"
    val ledger = s"${name}_ledger"
    spark.sql(
      s"CREATE TABLE $input ($columns) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', " +
        s"'delta.enableDeletionVectors' = '$dv')"
    )
    spark.sql(s"CREATE TABLE $ledger ($columns) USING DELTA")

    def append(rows: String): Unit =
      Seq(input, ledger).foreach(table => spark.sql(s"INSERT INTO $table VALUES $rows").collect())

    private def version: Long = spark.sql(s"DESCRIBE HISTORY $input").selectExpr("max(version)").head().getLong(0)

    /** A DELETE the view skips; returns the version before it. */
    def delete(condition: String): Long = {
      val before = version
      spark.sql(s"DELETE FROM $input WHERE $condition").collect()
      before
    }

    /** The source's retention: the deleted rows leave storage, so the version before the DELETE no longer reads. */
    def purge(before: Long): Unit = {
      if (dv) spark.sql(s"REORG TABLE $input APPLY (PURGE)").collect()
      vacuum(input)
      intercept[Exception](spark.sql(s"SELECT * FROM $input VERSION AS OF $before").collect())
      ()
    }
  }

  private def mode(dv: Boolean): String = if (dv) "deletion vectors" else "copy-on-write"

  private def create(view: String, query: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()

  private def entries(view: String): Vector[JsonNode] =
    json
      .readTree(MvCatalog.lookup(spark, TableIdentifier(view)).get.properties(DeltaSourcePolicy.Property))
      .get("sources")
      .elements()
      .asScala
      .toVector

  private def compensated(view: String): Long = entries(view).map(_.path("compensation").path("rows").asLong(0L)).sum

  /** The engine's defaults hold: each skipping input of `view` reads its snapshot and keeps no copy in its state. */
  private def defaults(view: String): Unit = {
    (
      FeatureGate.retainedCopyEnabled(spark),
      FeatureGate.retainedFloorPruningEnabled(spark),
      FeatureGate.retainedClockFloorEnabled(spark)
    ) shouldBe ((false, true, true))
    entries(view).foreach { entry =>
      Set("snapshot_feed", "snapshot") should contain(entry.path("accepted_source").asText())
      entry.has("history_id") shouldBe false
    }
  }

  Seq(true, false).foreach { dv =>
    val m = if (dv) "dv" else "cow"

    it(s"keeps a purged row's count and sum in its group as later rows join it (${mode(dv)})") {
      val feed                 = new Feed(s"sdr_agg_$m", "k STRING, v BIGINT", dv)
      val view                 = s"sdr_agg_${m}_mv"
      def query(table: String) = s"SELECT k, COUNT(*) AS n, SUM(v) AS total FROM $table GROUP BY k"
      feed.append("('a', 1), ('a', 2), ('b', 3), ('c', 4)")
      create(view, query(feed.input))
      defaults(view)
      val before = feed.delete("k IN ('a', 'b')")
      refreshMv(view)
      compensated(view) shouldBe 3L
      assertMvCorrect(view, query(feed.ledger))

      feed.purge(before)
      feed.append("('a', 10), ('b', 20), ('d', 5)")
      refreshMv(view)
      assertMvCorrect(view, query(feed.ledger))
      feed.append("('a', 100)")
      refreshMv(view)
      assertMvCorrect(view, query(feed.ledger))
    }

    it(s"recomputes a group with the rows a purged DELETE removed (${mode(dv)})") {
      val feed = new Feed(s"sdr_grp_$m", "k STRING, v BIGINT", dv)
      val view = s"sdr_grp_${m}_mv"
      def query(table: String) =
        s"SELECT k, COUNT(DISTINCT v) AS kinds, MAX(v) AS top, MIN(v) AS bottom FROM $table GROUP BY k"
      feed.append("('a', 1), ('a', 50), ('a', 99), ('b', 7)")
      create(view, query(feed.input))
      MvCatalog.lookup(spark, TableIdentifier(view)).get.refreshType shouldBe RefreshTypeCode.GroupRecompute
      defaults(view)
      val before = feed.delete("v IN (1, 99)")
      refreshMv(view)
      compensated(view) shouldBe 2L
      assertMvCorrect(view, query(feed.ledger))

      // Appends to group a recompute it from its accepted rows, so its purged extremes must still count.
      feed.purge(before)
      feed.append("('a', 50), ('a', 60), ('b', 8)")
      refreshMv(view)
      assertMvCorrect(view, query(feed.ledger))
    }

    it(s"joins a later fact row to a dimension row the source purged (${mode(dv)})") {
      val dim  = new Feed(s"sdr_dim_$m", "k STRING, label STRING", dv)
      val fact = new Feed(s"sdr_fact_$m", "id BIGINT, k STRING, amount BIGINT", dv)
      val view = s"sdr_join_${m}_mv"
      def query(f: String, d: String) =
        s"SELECT f.id, f.k, d.label, f.amount FROM $f AS f JOIN $d AS d ON f.k = d.k"
      dim.append("('a', 'alpha'), ('b', 'beta')")
      fact.append("(1, 'a', 10), (2, 'b', 20)")
      create(view, query(fact.input, dim.input))
      defaults(view)
      val before = dim.delete("k = 'a'")
      refreshMv(view)
      compensated(view) shouldBe 1L
      assertMvCorrect(view, query(fact.ledger, dim.ledger))

      dim.purge(before)
      fact.append("(3, 'a', 30), (4, 'b', 40)")
      refreshMv(view)
      assertMvCorrect(view, query(fact.ledger, dim.ledger))
    }

    it(s"keeps a purged row in its clock window until the window passes it (${mode(dv)})") {
      val feed = new Feed(s"sdr_clock_$m", "id STRING, ts TIMESTAMP", dv)
      val view = s"sdr_clock_${m}_mv"
      def query(table: String) =
        s"SELECT id, ts FROM $table WHERE ts >= CURRENT_TIMESTAMP() - INTERVAL 48 HOURS AND ts <= CURRENT_TIMESTAMP()"
      def frozen(table: String, n: Long) = query(table).replaceAll("(?i)current_timestamp\\(\\)", at(n))
      def refresh(n: Long): Unit = {
        EvaluationClock.withFixedClock(hours(n))(refreshMv(view))
        assertMvCorrect(view, frozen(feed.ledger, n))
      }
      feed.append(s"('old', ${at(-60)}), ('mid', ${at(-20)}), ('new', ${at(-2)})")
      EvaluationClock.withFixedClock(T0)(create(view, query(feed.input)))
      defaults(view)
      val before = feed.delete("id IN ('mid', 'new')")
      refresh(1)
      compensated(view) shouldBe 2L

      feed.purge(before)
      feed.append(s"('later', ${at(2)})")
      refresh(3)
      // The window passes 'mid' first, then 'new'.
      refresh(30)
      refresh(50)
    }

    it(s"keeps the purged rows across RESUME INPUTS, and restarts at a reset or a new CREATE (${mode(dv)})") {
      val feed                 = new Feed(s"sdr_resume_$m", "k STRING, v BIGINT", dv)
      val view                 = s"sdr_resume_${m}_mv"
      def query(table: String) = s"SELECT k, v FROM $table"
      feed.append("('a', 1), ('b', 2), ('c', 3)")
      create(view, query(feed.input))
      defaults(view)
      val before = feed.delete("k = 'a'")
      refreshMv(view)
      compensated(view) shouldBe 1L
      feed.purge(before)

      // A week without a refresh: compaction and VACUUM remove the files of appends the view has not read.
      feed.append("('d', 4)")
      feed.append("('e', 5)")
      spark.sql(s"OPTIMIZE ${feed.input}").collect()
      vacuum(feed.input)
      val refused = intercept[Exception](refreshMv(view))
      Iterator
        .iterate[Throwable](refused)(_.getCause)
        .takeWhile(_ != null)
        .exists(_.isInstanceOf[OpenIvmInputRebaselineRequiredException]) shouldBe true
      // RESUME re-cuts the input at its current snapshot and carries its compensation: the purged row stays.
      sql(s"ALTER MATERIALIZED VIEW $view RESUME INPUTS FROM CURRENT SNAPSHOT").collect()
      entries(view).head.get("resumed").get("accepted_rows").asText() shouldBe "compensated_snapshot"
      compensated(view) shouldBe 1L
      assertMvCorrect(view, query(feed.ledger))

      // A whole-table overwrite of the source restarts its accepted rows at the new rows: the purged row goes.
      Seq(feed.input, feed.ledger).foreach { table =>
        spark.sql(s"INSERT OVERWRITE TABLE $table VALUES ('f', 6), ('b', 2)").collect()
      }
      refreshMv(view)
      compensated(view) shouldBe 0L
      assertMvCorrect(view, query(feed.ledger))

      // A new CREATE reads the source as it is now, without rows an earlier DELETE removed.
      feed.delete("k = 'b'")
      refreshMv(view)
      assertMvCorrect(view, query(feed.ledger))
      sql(s"DROP MATERIALIZED VIEW $view").collect()
      create(view, query(feed.input))
      compensated(view) shouldBe 0L
      assertMvCorrect(view, query(feed.input))
    }
  }
}
