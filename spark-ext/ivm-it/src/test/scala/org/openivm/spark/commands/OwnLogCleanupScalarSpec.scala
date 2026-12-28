package org.openivm.spark.commands

import java.io.File
import java.net.URI

/** A scalar aggregate's refresh deletes and inserts its row in two commits and reads the rows it started from after
  * them. Once its table's log is older than `delta.logRetentionDuration`, log cleanup after the checkpoint of one of
  * those commits removes the version the view recorded. The refresh still reads that version's rows, and stays
  * incremental and exact. A refresh that stops before publishing its commits leaves that version behind the table,
  * which no RESTORE returns to once log cleanup removed it or VACUUM deleted a file it holds (#337): when the stopped
  * refresh left its writes unmarked, as a release before #389 did, AUTO recomputes the view, and STRICT refuses until
  * the rebuild it names. A stopped refresh that marked its final write is published as it is instead.
  */
class OwnLogCleanupScalarSpec extends OwnLogCleanupScenarios("own-log-cleanup-scalar") {

  private def scalar(src: String) = s"SELECT COUNT(*) AS n, SUM(v) AS s, MAX(v) AS m FROM $src"

  // The refresh commits and stops before it publishes them, with its final write marked or not.
  private def stop(mv: String, marked: Boolean): Unit = {
    val recorded = meta(mv).lastVersion
    spark.conf.set(RefreshCommitEvidence.UnmarkedKey, (!marked).toString)
    try
      intercept[RuntimeException] {
        CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("stopped"))(refresh(mv))
      }.getMessage should include("stopped")
    finally spark.conf.unset(RefreshCommitEvidence.UnmarkedKey)
    meta(mv).lastVersion shouldBe recorded
    mvDataVersion(mv) should be > recorded
  }

  private def refuses(strict: String, query: String): Unit = {
    val before = progress(strict)
    intercept[Exception](refresh(strict)).getMessage should (include("INCREMENTAL STRICT") and
      include(s"$strict` SET REFRESH POLICY FULL") and include("then SET REFRESH POLICY INCREMENTAL STRICT"))
    progress(strict) shouldBe before
    sql(s"ALTER MATERIALIZED VIEW $strict SET REFRESH POLICY FULL")
    sql(s"ALTER MATERIALIZED VIEW $strict SET REFRESH POLICY INCREMENTAL STRICT")
    assertMvCorrect(strict, query)
  }

  /** AUTO and STRICT scalar views, refreshed once; `cleanup` then removes what their recorded versions hold. */
  private def recovers(p: String, marked: Boolean, cleanup: String => Unit): Unit = {
    val src    = source(p)
    val query  = scalar(src)
    val auto   = s"${p}_auto"
    val strict = s"${p}_strict"
    create(auto, query)
    create(strict, query, strict = true)
    sql(s"INSERT INTO $src VALUES (5,'a',50)")
    refreshed(Seq(auto -> query, strict -> query))
    sql(s"UPDATE $src SET v = v + 1 WHERE id = 2")
    Seq(auto, strict).foreach(cleanup)
    sql(s"DELETE FROM $src WHERE id = 3")

    if (marked)
      // The next refresh publishes the stopped one as it is and needs no file of the version behind it.
      refreshed(Seq(auto -> query, strict -> query))
    else {
      refresh(auto) shouldBe ("full_refresh_executed" -> "state_lag")
      assertMvCorrect(auto, query)
      meta(auto).lastVersion shouldBe mvDataVersion(auto)
      refuses(strict, query)
    }

    sql(s"UPDATE $src SET v = v + 1 WHERE id = 1")
    sql(s"INSERT INTO $src VALUES (6,'b',60)")
    refreshed(Seq(auto -> query, strict -> query))
  }

  it("refreshes an aged scalar aggregate incrementally after its own log cleanup removed the version it started from") {
    val src     = source("olcn")
    val query   = scalar(src)
    val views   = Seq("olcn_auto", "olcn_strict", "olcn_grouped")
    val queries = Map(views(0) -> query, views(1) -> query, views(2) -> aggregate(src))
    create(views(0), query)
    create(views(1), query, strict = true)
    create(views(2), aggregate(src))
    sql(s"INSERT INTO $src VALUES (5,'a',50)")
    refreshed(views.map(mv => mv -> queries(mv)))
    views.foreach(mv => age(mv, meta(mv).lastVersion))
    newProcess()
    sql(s"UPDATE $src SET v = v + 1 WHERE id = 2")
    sql(s"DELETE FROM $src WHERE id = 3")
    views.foreach { mv =>
      val recorded = meta(mv).lastVersion
      refreshed(Seq(mv -> queries(mv)))
      withClue(mv)(commits(mv).head should be > recorded)
    }
    sql(s"INSERT INTO $src VALUES (6,'b',60)")
    refreshed(views.map(mv => mv -> queries(mv)))
  }

  private def logCleanup(marked: Boolean)(mv: String): Unit = {
    val recorded = meta(mv).lastVersion
    age(mv, recorded)
    newProcess()
    stop(mv, marked)
    commits(mv).head should be > recorded
  }

  it("recomputes an AUTO scalar aggregate whose stopped refresh's own log cleanup removed its recorded version") {
    recovers("olcs", marked = false, logCleanup(marked = false))
  }

  it("publishes a scalar aggregate's stopped refresh after its own log cleanup removed its recorded version") {
    recovers("olcp", marked = true, logCleanup(marked = true))
  }

  it("recomputes an AUTO scalar aggregate after VACUUM deleted the file its stopped refresh's delete retired") {
    recovers("olcv", marked = false, { mv => stop(mv, marked = false); purge(mv) })
  }

  it("publishes a scalar aggregate's stopped refresh after VACUUM deleted the file its delete retired") {
    recovers("olcw", marked = true, { mv => stop(mv, marked = true); purge(mv) })
  }

  // VACUUM without retention deletes every data file that the table's current version does not hold.
  private def purge(mv: String): Unit = {
    val dir    = new File(new URI(meta(mv).location))
    def files  = dir.listFiles().count(_.getName.endsWith(".parquet"))
    val before = files
    val check  = "spark.databricks.delta.retentionDurationCheck.enabled"
    spark.conf.set(check, "false")
    try spark.sql(s"VACUUM delta.`${meta(mv).location}` RETAIN 0 HOURS").collect()
    finally spark.conf.unset(check)
    files should be < before
  }
}
