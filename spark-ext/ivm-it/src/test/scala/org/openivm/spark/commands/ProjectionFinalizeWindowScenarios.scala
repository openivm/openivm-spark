package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  ChangeFeedMode,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  RefreshProfileCatalog,
  StagingCatalog
}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import scala.util.Try

/** A second session commits to a filtered single-source projection's target after its refresh wrote the target and
  * before the refresh finalizes. The refresh must not publish that commit. It refuses before the catalog, the receipts
  * or the input advance. After a DELETE or a foreign append, INCREMENTAL STRICT keeps refusing and AUTO recomputes
  * exactly; after a RESTORE to the recorded version, the input is still pending and the next refresh applies it.
  */
abstract class ProjectionFinalizeWindowScenarios extends IvmParitySpecBase("projection-finalize-window") {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StrictRepairEnabledKey   -> "false",
    FeatureGate.ProfileRefreshKey        -> "true"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private def meta(mv: String): MvMetadata = MvCatalog.lookupStored(spark, TableIdentifier(mv)).get
  private def receipts(mv: String): Int =
    RefreshProfileCatalog
      .scanAll(spark)
      .count(s => s.viewName.split('.').last == mv && s.stepName == RefreshEvidence.StepName)
  private def pending(mv: String): Int = {
    val m = meta(mv)
    StagingCatalog.collectFor(spark, mv, m.sourceTables, m.sourceWatermarks).size
  }
  private def refresh(mv: String): Try[String] =
    Try(sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome"))
  private def messages(failure: Throwable): String =
    Iterator.iterate(failure)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString(" <- ")

  private val writes: Seq[(String, (String, Long) => String)] = Seq(
    "RESTORE"        -> ((location, recorded) => s"RESTORE TABLE delta.`$location` TO VERSION AS OF $recorded"),
    "DELETE"         -> ((location, _) => s"DELETE FROM delta.`$location` WHERE id = 4"),
    "foreign append" -> ((location, _) => s"INSERT INTO delta.`$location` SELECT * FROM delta.`$location` WHERE id = 1")
  )

  for {
    (policy, p)          <- Seq("INCREMENTAL STRICT" -> "s", "AUTO" -> "a")
    ((label, write), wi) <- writes.zipWithIndex
  } it(s"does not publish a $label from another session during an $policy filtered projection's finalization") {
    val src   = s"pfw_$p${wi}_facts"
    val mv    = s"pfw_$p${wi}_mv"
    val query = s"SELECT id, k FROM $src WHERE k > 0"
    sql(s"CREATE TABLE $src (id INT, k INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,1),(2,0),(3,2)")
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )
    sql(s"INSERT INTO $src VALUES (4,3),(5,0)")
    val before = meta(mv)
    val r0     = receipts(mv)
    def unchanged(): Unit = {
      val after = meta(mv)
      after.lastVersion shouldBe before.lastVersion
      after.changeWatermarks shouldBe before.changeWatermarks
      after.sourceWatermarks shouldBe before.sourceWatermarks
      receipts(mv) shouldBe r0
      if (changeFeedMode == ChangeFeedMode.Intercept) pending(mv) should be > 0
    }

    var fired = false
    val first = CommandConcurrencyInjection.withBeforeRefreshFinalize {
      if (!fired) {
        fired = true
        spark.newSession().sql(write(before.location, before.lastVersion)).collect()
      }
    }(refresh(mv))
    fired shouldBe true
    // CDF verifies the projection's own output before the general publication check.
    val expected =
      if (changeFeedMode == ChangeFeedMode.Cdf) "Unproven projection output" else "committed by another writer"
    messages(first.failed.get) should include(expected)
    unchanged()

    val retry = refresh(mv)
    if (policy == "AUTO" || label == "RESTORE") {
      retry.get should (be("incremental_executed") or be("full_refresh_executed"))
      assertMvCorrect(mv, query)
      sql(s"INSERT INTO $src VALUES (6,6)")
      refresh(mv).get shouldBe "incremental_executed"
      assertMvCorrect(mv, query)
    } else {
      messages(retry.failed.get) should include("INCREMENTAL STRICT refuses")
      unchanged()
    }
  }
}

class ProjectionFinalizeWindowSpec    extends ProjectionFinalizeWindowScenarios with InterceptMode
class ProjectionFinalizeWindowCdfSpec extends ProjectionFinalizeWindowScenarios with CdfMode
