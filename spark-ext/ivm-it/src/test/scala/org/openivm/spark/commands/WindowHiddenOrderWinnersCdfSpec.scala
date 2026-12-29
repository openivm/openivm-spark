package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.DataFrame
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.concurrent.atomic.AtomicLong

/** The latest version of each account in an append-only history, where a column the view does not output breaks ties
  * between versions that start together. A version that starts later than the stored one replaces it without a read of
  * the history.
  */
class WindowHiddenOrderWinnersCdfSpec extends IvmParitySpecBase("window-hidden-order-winners") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash     = "0123456789abcdef0123456789abcdef"
  private val history  = "who_history"
  private val view     = "who_current"
  private val child    = "who_plans"
  private val accounts = 600L
  private val versions = 8L
  private val columns  = Seq("account", "started", "plan", "display_name")

  private val query =
    s"""WITH latest_version AS (
       |  SELECT account, started, plan, name_local, name_raw,
       |    ROW_NUMBER() OVER (
       |      PARTITION BY account ORDER BY started DESC, row_id DESC, plan DESC, name_local DESC, name_raw DESC
       |    ) AS rn
       |  FROM $history WHERE is_current = TRUE
       |)
       |SELECT account, started, plan, COALESCE(NULLIF(name_local, ''), NULLIF(name_raw, '')) AS display_name
       |FROM latest_version WHERE rn = 1""".stripMargin
  private val plans = s"SELECT plan, COUNT(*) AS accounts FROM $view GROUP BY plan"

  private def at(version: Any) = s"timestamp_seconds(1700000000 + $version)"

  /** A version of `account` that starts `version` seconds in. */
  private def append(rows: (Long, String, Long, String, Boolean)*): Unit =
    sql(
      s"INSERT INTO $history VALUES " + rows
        .map { case (id, account, version, plan, current) =>
          s"($id, $account, ${at(version)}, $current, '$plan', '', 'name of $account')"
        }
        .mkString(", ")
    )

  private final class Refreshed(
      val steps: Map[String, String],
      val shuffled: Long,
      val read: Long,
      val changes: Long
  ) {
    override def toString: String = s"steps=$steps shuffled=$shuffled read=$read changes=$changes"
  }

  /** Refreshes the view and its consumer, and checks both and the view's change feed against the history. */
  private def refresh(): Refreshed = {
    val before   = mvDataVersion(view)
    val shuffled = new AtomicLong()
    val read     = new AtomicLong()
    val tasks = new SparkListener {
      override def onTaskEnd(end: SparkListenerTaskEnd): Unit = Option(end.taskMetrics).foreach { m =>
        shuffled.addAndGet(m.shuffleWriteMetrics.recordsWritten)
        read.addAndGet(m.inputMetrics.recordsRead)
      }
    }
    val sc = spark.sparkContext
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(tasks)
    val receipt =
      try {
        val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
        OpenIvmCostCountBus.drain(sc)
        row
      } finally sc.removeSparkListener(tasks)
    receipt.getAs[String]("outcome") shouldBe "incremental_executed"
    val after = mvDataVersion(view)
    after should be <= before + 1
    assertMvCorrect(view, query)

    def rows(frame: DataFrame) = frame.select(columns.head, columns.tail: _*)
    val path                   = mvDataLocation(view)
    val previous               = rows(spark.read.format("delta").option("versionAsOf", before).load(path))
    val current                = rows(spark.table(view))
    val feed =
      if (after == before) None
      else Some(spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", after).load(path))
    def images(kinds: String) = feed.fold(current.limit(0))(f => rows(f.where(s"_change_type IN ($kinds)")))
    val added                 = images("'insert','update_postimage'")
    val removed               = images("'delete','update_preimage'")
    withClue("the change feed leads from the previous rows to the current ones: ") {
      previous.union(added).exceptAll(current.union(removed)).count() shouldBe 0L
      current.union(removed).exceptAll(previous.union(added)).count() shouldBe 0L
    }
    refreshMv(child)
    assertMvCorrect(child, plans)
    val steps = RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == receipt.getAs[String]("refresh_id"))
      .filter(_.stepName.startsWith("window_cdf_"))
      .map(s => s.stepName -> s.detail)
      .toMap
    new Refreshed(steps, shuffled.get(), read.get(), added.count() + removed.count())
  }

  it("decides appended versions against the stored rows, and replays ties, updates and deletes") {
    sql(
      s"""CREATE TABLE $history (row_id BIGINT, account INT, started TIMESTAMP, is_current BOOLEAN, plan STRING,
         |  name_local STRING, name_raw STRING) USING DELTA""".stripMargin
    )
    // Long names in the versions the view stores: a MERGE into a view of more than 16 MiB marks the rows it replaces
    // instead of copying the files they are in, and so has no use for the other stored rows.
    // Account 8 keeps a short one, which a later batch repeats.
    sql(
      s"""INSERT INTO $history
         |SELECT a.id * 100 + v.id, CAST(a.id AS INT), ${at("v.id")}, true, concat('plan-', v.id % 3), '',
         |  CASE WHEN v.id = ${versions - 1L} AND a.id <> 8 THEN
         |    concat_ws('', transform(sequence(1, 1000), i -> sha2(concat(a.id, '-', i), 256)))
         |  ELSE concat('name of ', a.id) END
         |FROM range($accounts) a CROSS JOIN range($versions) v""".stripMargin
    )
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    sql(s"CREATE MATERIALIZED VIEW $child AS $plans")
    val stored = accounts * versions

    // Three accounts get a later version and one account is new. An earlier version, and one that is not current,
    // change nothing.
    append(
      (90001L, "1", 20L, "plan-new", true),
      (90002L, "2", 20L, "plan-new", true),
      (90003L, "3", 21L, "plan-0", true),
      (90004L, "4", -5L, "plan-old", true),
      (90005L, "5", 20L, "plan-off", false),
      (90006L, "1000", 1L, "plan-new", true)
    )
    val later = refresh()
    withClue(s"$later: ") {
      later.steps.get("window_cdf_append_eligibility") shouldBe Some("eligible")
      later.steps.get("window_cdf_winners") shouldBe Some("upsert")
      // Three replaced rows and one new one. An account whose stored row stays publishes nothing.
      later.changes shouldBe 7L
      // Neither the history nor the stored rows are shuffled, and the history is not read.
      later.shuffled should be < accounts
      later.read should be < stored
    }

    // A version that starts with the stored one is decided by the hidden column: the refresh replays its program.
    append((90007L, "6", versions - 1L, "plan-tied", true), (1L, "7", versions - 1L, "plan-lost", true))
    val tied = refresh()
    withClue(s"$tied: ") {
      tied.steps.get("window_cdf_winners") shouldBe Some("tie")
      tied.steps.get("window_cdf_append_fallback") shouldBe Some("reason=tied_keys;commits=1")
    }
    spark.table(view).where("account = 6").select("plan").head().getString(0) shouldBe "plan-tied"
    spark.table(view).where("account = 7").select("plan").head().getString(0) should not be "plan-lost"

    // The stored version arrives again, and the NULL account arrives first.
    val again = spark.table(view).where("account = 8").select("plan").head().getString(0)
    append((90008L, "8", versions - 1L, again, true), (90009L, "NULL", 1L, "plan-none", true))
    val repeated = refresh()
    withClue(s"$repeated: ") {
      repeated.steps.get("window_cdf_winners") shouldBe Some("append")
      repeated.changes shouldBe 1L
    }
    append((90010L, "8", versions - 1L, again, true))
    val unchanged = refresh()
    withClue(s"$unchanged: ") {
      unchanged.steps.get("window_cdf_winners") shouldBe Some("unchanged")
      unchanged.changes shouldBe 0L
    }
    append((90011L, "NULL", 2L, "plan-null", true))
    val nullKey = refresh()
    withClue(s"$nullKey: ") {
      nullKey.steps.get("window_cdf_winners") shouldBe Some("upsert")
      nullKey.changes shouldBe 2L
      nullKey.shuffled should be < accounts
    }

    // Updates and deletes are not appends: the compiled program recomputes their accounts.
    sql(s"UPDATE $history SET plan = 'plan-updated' WHERE account = 9 AND started = ${at(versions - 1L)}")
    sql(s"UPDATE $history SET is_current = false WHERE account = 10 AND started = ${at(versions - 1L)}")
    val updated = refresh()
    withClue(s"$updated: ") {
      updated.steps.get("window_cdf_winners") shouldBe None
      updated.changes shouldBe 4L
    }
    sql(s"DELETE FROM $history WHERE account = 11 AND started = ${at(versions - 1L)}")
    sql(s"DELETE FROM $history WHERE account = 12")
    sql(s"DELETE FROM $history WHERE row_id = 90001")
    val deleted = refresh()
    withClue(s"$deleted: ") {
      deleted.steps.get("window_cdf_winners") shouldBe None
      spark.table(view).where("account = 12").count() shouldBe 0L
    }
    // An append and a delete in one batch are not an append either.
    append((90012L, "13", 30L, "plan-mixed", true))
    sql(s"DELETE FROM $history WHERE account = 14 AND started = ${at(versions - 1L)}")
    refresh().steps.get("window_cdf_winners") shouldBe None

    // Appends after them decide against the rows those refreshes stored.
    append((90013L, "11", 40L, "plan-back", true), (90014L, "12", 40L, "plan-back", true))
    val resumed = refresh()
    withClue(s"$resumed: ") {
      resumed.steps.get("window_cdf_winners") shouldBe Some("upsert")
      resumed.changes shouldBe 3L
      resumed.shuffled should be < accounts
    }
    append((90015L, "2000", 1L, "plan-new", true), (90016L, "2001", 1L, "plan-new", true))
    val added = refresh()
    withClue(s"$added: ") {
      added.steps.get("window_cdf_winners") shouldBe Some("append")
      added.changes shouldBe 2L
    }
  }
}
