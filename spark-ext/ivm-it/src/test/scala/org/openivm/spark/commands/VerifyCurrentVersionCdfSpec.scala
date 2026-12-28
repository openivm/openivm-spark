package org.openivm.spark.commands

import scala.util.Try

import org.openivm.spark.common.{DeltaCommitClassifier, MvCatalog}
import org.openivm.spark.parity.base.CdfMode

/** Without AT REFRESH, VERIFY checks the rows readers see (#440). A view whose table holds commits after its published
  * version that no recorded refresh made is UNAVAILABLE, naming both versions and the commits, while commits that keep
  * its rows leave it verifiable.
  */
class VerifyCurrentVersionCdfSpec extends VerifyMaterializedViewSpecBase("verify-current-cdf") with CdfMode {

  private def view(prefix: String, policy: String = "INCREMENTAL STRICT"): String = {
    sql(s"CREATE TABLE ${prefix}_src (id INT, g STRING, v INT) USING DELTA")
    sql(s"INSERT INTO ${prefix}_src VALUES (1, 'a', 1), (2, 'a', 2), (3, 'b', 3)")
    sql(
      s"CREATE MATERIALIZED VIEW ${prefix}_agg REFRESH POLICY $policy AS " +
        s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM ${prefix}_src GROUP BY g"
    )
    sql(s"INSERT INTO ${prefix}_src VALUES (4, 'a', 4)")
    refreshMv(s"${prefix}_agg")
    s"${prefix}_agg"
  }

  private def head(mv: String): Long = DeltaCommitClassifier.latestVersion(spark, mvDataLocation(mv))

  private def published(mv: String): Long =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.lastVersion

  private def operation(mv: String): String =
    spark.sql(s"DESCRIBE HISTORY delta.`${mvDataLocation(mv)}` LIMIT 1").head().getAs[String]("operation")

  /** VERIFY refuses `mv` with TARGET_ADVANCED, naming the table's head, the published version and `commit`. */
  private def advanced(mv: String, commit: String): Unit = {
    val row     = verify(mv)
    val message = row.getAs[String]("message")
    withClue(s"$message: ") {
      outcome(row) shouldBe (("UNAVAILABLE", "TARGET_ADVANCED"))
      message should include(s"Version ${head(mv)} of")
      message should include(s"version ${published(mv)}, which refresh ${row.getAs[String]("refresh_id")}")
      message should include(commit)
      counts(row) shouldBe ((null, null, null, null))
    }
  }

  it("is UNAVAILABLE after an UPDATE no refresh made, while AT REFRESH still checks the refresh's own rows") {
    val mv        = view("vcu")
    val refreshed = verify(mv)
    outcome(refreshed) shouldBe (("PASS", null))
    sql(s"UPDATE delta.`${mvDataLocation(mv)}` SET s = s + 1000 WHERE g = 'a'")
    advanced(mv, s"version ${head(mv)} (UPDATE)")
    outcome(verify(mv, Some(refreshed.getAs[String]("refresh_id")))) shouldBe (("PASS", null))
    // INCREMENTAL STRICT refuses to refresh over the commit, so the view stays unverifiable.
    Try(refreshMv(mv)).isFailure shouldBe true
    advanced(mv, s"version ${head(mv)} (UPDATE)")
  }

  it("is UNAVAILABLE after a RESTORE to a version the last refresh did not commit") {
    val mv = view("vcr", policy = "AUTO")
    outcome(verify(mv)) shouldBe (("PASS", null))
    sql(s"RESTORE TABLE delta.`${mvDataLocation(mv)}` TO VERSION AS OF 0")
    advanced(mv, s"version ${head(mv)} (RESTORE)")
  }

  it("is UNAVAILABLE after a refresh stopped after its target commit") {
    val mv = view("vcs")
    outcome(verify(mv)) shouldBe (("PASS", null))
    sql("INSERT INTO vcs_src VALUES (5, 'b', 5)")
    val stopped = Try {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("stopped"))(refreshMv(mv))
    }
    stopped.isFailure shouldBe true
    withClue(s"published ${published(mv)}, head ${head(mv)}, last ${operation(mv)}: ") {
      head(mv) should be > published(mv)
      operation(mv) should not be "RESTORE"
    }
    advanced(mv, s"version ${head(mv)} (")
  }

  it("still passes after commits that keep the rows: OPTIMIZE, and a RESTORE back to the refreshed version") {
    // One row per file, so OPTIMIZE has files to compact. VERIFY runs with the setting the refresh recorded.
    spark.conf.set("spark.sql.files.maxRecordsPerFile", "1")
    try rowsKept()
    finally spark.conf.unset("spark.sql.files.maxRecordsPerFile")
  }

  private def rowsKept(): Unit = {
    val mv        = view("vck")
    val location  = mvDataLocation(mv)
    val committed = published(mv)
    sql(s"OPTIMIZE delta.`$location`")
    withClue("OPTIMIZE committed nothing: ")(head(mv) should be > committed)
    val optimized = verify(mv)
    outcome(optimized) shouldBe (("PASS", null))
    optimized.getAs[Long]("target_version") shouldBe committed
    sql(s"UPDATE delta.`$location` SET s = s + 1000 WHERE g = 'a'")
    advanced(mv, s"version ${head(mv)} (UPDATE)")
    sql(s"RESTORE TABLE delta.`$location` TO VERSION AS OF $committed")
    outcome(verify(mv)) shouldBe (("PASS", null))
  }
}
