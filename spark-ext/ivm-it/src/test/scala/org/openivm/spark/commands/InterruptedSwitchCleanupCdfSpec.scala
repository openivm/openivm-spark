package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A refresh policy switch of a HAVING view journals the backing table's version and pins the public view to it while
  * it rewrites the backing table. When the switch stops after that rewrite and VACUUM deleted the files the journaled
  * version holds, neither the committed result nor its layout can be restored (#337). The public view stays on that
  * version, so readers fail instead of reading rows of another layout, every refresh refuses typed and names DROP and
  * CREATE, and those rebuild the view exactly.
  */
class InterruptedSwitchCleanupCdfSpec extends IvmParitySpecBase("interrupted-switch-cleanup") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  it("refuses a HAVING view typed after VACUUM deleted the files its stopped switch journaled, until DROP and CREATE") {
    val view = "isw_mv"
    val body = "SELECT region, SUM(amount) AS total FROM isw_src GROUP BY region HAVING SUM(amount) > 25"
    sql("CREATE TABLE isw_src (id INT, region STRING, amount INT) USING DELTA")
    sql("INSERT INTO isw_src VALUES (1, 'a', 10), (2, 'b', 30), (3, 'c', 20), (4, 'a', 25), (5, 'd', 40)")
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY FULL AS $body")
    sql("INSERT INTO isw_src VALUES (10, 'c', 45), (11, 'e', 7)")
    val location = mvDataLocation(view)
    val failure = intercept[Exception] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize {
        // VACUUM without retention deletes the files the switch's rewrite retired, which the journaled version holds.
        val check = "spark.databricks.delta.retentionDurationCheck.enabled"
        spark.conf.set(check, "false")
        try spark.sql(s"VACUUM delta.`$location` RETAIN 0 HOURS").collect()
        finally spark.conf.unset(check)
        throw new IllegalStateException("stopped")
      }(sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL"))
    }
    Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).map(_.getMessage).toList should
      contain("stopped")
    intercept[Exception](spark.table(view).collect())
    (1 to 2).foreach { attempt =>
      val refused = intercept[Exception](sql(s"REFRESH MATERIALIZED VIEW $view"))
      withClue(s"refresh $attempt: ${refused.getMessage}: ") {
        refused shouldBe an[AnalysisException]
        refused.getMessage should (include("interrupted refresh policy change") and
          include("DROP MATERIALIZED VIEW") and include(s"$view` and CREATE it again"))
        refused.getMessage should not include "RESTORE"
      }
    }
    sql(s"DROP MATERIALIZED VIEW $view")
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY FULL AS $body")
    assertMvCorrect(view, body)
  }
}
