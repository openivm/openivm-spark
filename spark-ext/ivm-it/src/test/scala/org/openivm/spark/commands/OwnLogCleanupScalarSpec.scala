package org.openivm.spark.commands

import java.io.File
import java.net.URI

import scala.util.Try

/** A refresh that commits and stops before publishing leaves a view's recorded version behind its table. The next
  * refresh restores that version only while Delta can rebuild it, which cleanup can prevent. A scalar aggregate's
  * refresh deletes and inserts its row in two commits. When its table's log aged past `delta.logRetentionDuration`,
  * Delta's log cleanup after the checkpoint of one of those commits removes the version the view recorded, which the
  * refresh still reads, so it can stop before publishing its commits (#337). A VACUUM can also delete the file holding
  * the row such a refresh deleted. No RESTORE returns to that version: AUTO recomputes the view, and STRICT refuses
  * until the rebuild it names. A grouped aggregate stays incremental.
  */
class OwnLogCleanupScalarSpec extends OwnLogCleanupScenarios("own-log-cleanup-scalar") {

  private def scalar(src: String) = s"SELECT COUNT(*) AS n, SUM(v) AS s, MAX(v) AS m FROM $src"

  private def refuses(strict: String, query: String): Unit = {
    val before = progress(strict)
    intercept[Exception](refresh(strict)).getMessage should (include("INCREMENTAL STRICT") and
      include(s"$strict` SET REFRESH POLICY FULL") and include("then SET REFRESH POLICY INCREMENTAL STRICT"))
    progress(strict) shouldBe before
    sql(s"ALTER MATERIALIZED VIEW $strict SET REFRESH POLICY FULL")
    sql(s"ALTER MATERIALIZED VIEW $strict SET REFRESH POLICY INCREMENTAL STRICT")
    assertMvCorrect(strict, query)
  }

  it("recomputes an AUTO scalar aggregate whose stopped refresh's own log cleanup removed its recorded version") {
    val src     = source("olcs")
    val query   = scalar(src)
    val auto    = "olcs_auto"
    val strict  = "olcs_strict"
    val grouped = "olcs_grouped"
    create(auto, query)
    create(strict, query, strict = true)
    create(grouped, aggregate(src))
    sql(s"INSERT INTO $src VALUES (5,'a',50)")
    sql(s"UPDATE $src SET v = v + 1 WHERE id = 2")
    refreshed(Seq(auto -> query, strict -> query, grouped -> aggregate(src)))
    Seq(auto, strict, grouped).foreach(mv => age(mv, meta(mv).lastVersion))
    newProcess()
    sql(s"INSERT INTO $src VALUES (6,'b',60)")
    sql(s"UPDATE $src SET g = 'a', v = 45 WHERE id = 4")
    sql(s"DELETE FROM $src WHERE id = 3")
    // The scalar refresh can fail reading the version its own cleanup removed, after both of its commits.
    val first = Seq(auto, strict).map(mv => mv -> Try(refresh(mv))).toMap
    refreshed(Seq(grouped -> aggregate(src)))
    sql(s"INSERT INTO $src VALUES (7,'a',70)")

    refresh(auto)._1 shouldBe (if (first(auto).isSuccess) "incremental_executed" else "full_refresh_executed")
    assertMvCorrect(auto, query)
    meta(auto).lastVersion shouldBe mvDataVersion(auto)
    if (first(strict).isSuccess) refreshed(Seq(strict -> query)) else refuses(strict, query)
    refreshed(Seq(grouped -> aggregate(src)))

    sql(s"UPDATE $src SET v = v + 1 WHERE id = 1")
    sql(s"DELETE FROM $src WHERE id = 6")
    refreshed(Seq(auto -> query, strict -> query, grouped -> aggregate(src)))
  }

  it("recomputes an AUTO scalar aggregate after VACUUM deleted the file its stopped refresh's delete retired") {
    val src    = source("olcv")
    val query  = scalar(src)
    val auto   = "olcv_auto"
    val strict = "olcv_strict"
    create(auto, query)
    create(strict, query, strict = true)
    sql(s"INSERT INTO $src VALUES (5,'a',50)")
    refreshed(Seq(auto -> query, strict -> query))
    sql(s"UPDATE $src SET v = v + 1 WHERE id = 2")
    Seq(auto, strict).foreach { mv =>
      val recorded = meta(mv).lastVersion
      val stop = intercept[RuntimeException] {
        CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("stopped"))(refresh(mv))
      }
      stop.getMessage should include("stopped")
      meta(mv).lastVersion shouldBe recorded
      mvDataVersion(mv) should be > recorded
      purge(mv)
    }
    sql(s"DELETE FROM $src WHERE id = 3")

    refresh(auto) shouldBe ("full_refresh_executed" -> "state_lag")
    assertMvCorrect(auto, query)
    meta(auto).lastVersion shouldBe mvDataVersion(auto)
    refuses(strict, query)

    sql(s"UPDATE $src SET v = v + 1 WHERE id = 1")
    sql(s"INSERT INTO $src VALUES (6,'b',60)")
    refreshed(Seq(auto -> query, strict -> query))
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
