package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.analyzer.DeltaWriteTransactions
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A refresh that loses the rows it kept of a floating-point sum runs once more, from the stored state (#842). */
class LostExecutorRetryCdfSpec extends IvmParitySpecBase("lost-executor-retry") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey     -> "true",
    FeatureGate.LookupCacheEnabledKey -> "true"
  )

  private def create(name: String, query: String => String): (String, String) = {
    val (rows, view) = (s"ler_${name}_rows", s"ler_$name")
    sql(s"CREATE TABLE $rows (k INT, n INT, d DOUBLE, ts TIMESTAMP) USING DELTA")
    sql(
      s"INSERT INTO $rows SELECT CAST(id % 5 AS INT), CAST(id AS INT), id / 8, current_timestamp() - INTERVAL 1 DAY " +
        "FROM range(50)"
    )
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS ${query(rows)}")
    sql(s"INSERT INTO $rows VALUES (1, 100, 0.25D, current_timestamp()), (9, 101, 0.75D, current_timestamp())")
    sql(s"DELETE FROM $rows WHERE n = 11 OR k = 3")
    (view, query(rows))
  }

  private def log(view: String): DeltaLog =
    DeltaLog.forTable(spark, new Path(MvCatalog.lookup(spark, TableIdentifier(view)).get.location))

  /** Refreshes `view`; its first `times` writes lose every block of the kept rows. Returns how many lost one. */
  private def losing(view: String, times: Int)(meanwhile: => Unit = ())(check: => Unit): Int = {
    val target = log(view).dataPath
    var lost   = 0
    DeltaWriteTransactions.watching { txn =>
      if (txn.deltaLog.dataPath == target && lost < times) {
        val kept = spark.sparkContext.getPersistentRDDs.values.filter(_.isCheckpointed)
        kept should not be empty
        kept.foreach(_.unpersist(blocking = true))
        lost += 1
        DeltaWriteTransactions.asAnotherWriter(meanwhile)
      }
    }(check)
    lost
  }

  private def retries(view: String): Int =
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(view) && r.stepName == "lost_block_retry")

  private def grouped(rows: String) = s"SELECT k, SUM(d) AS total, MAX(d) AS top FROM $rows GROUP BY k"

  Seq[(String, String => String)](
    "grouped" -> grouped,
    "window"  -> (rows => s"SELECT k, n, SUM(d) OVER (PARTITION BY k ORDER BY n) AS running FROM $rows"),
    "clock" -> (rows =>
      s"SELECT k, SUM(d) AS total FROM $rows WHERE ts >= current_timestamp() - INTERVAL 7 DAYS GROUP BY k"
    )
  ).foreach { case (name, query) =>
    it(s"computes the changes of a $name sum again after losing them") {
      val (view, expected) = create(name, query)
      val before           = log(view).update().version
      losing(view, times = 1)()(refreshMv(view)) shouldBe 1
      retries(view) shouldBe 1
      log(view).update().version should be > before
      assertMvCorrect(view, expected)
    }
  }

  it("fails without a write when the retry loses them too, and the next refresh is exact") {
    val (view, expected) = create("twice", grouped)
    val before           = log(view).update().version
    losing(view, times = Int.MaxValue)() {
      the[IllegalStateException].thrownBy(refreshMv(view)).getMessage should include("with an executor twice")
    } shouldBe 2
    log(view).update().version shouldBe before
    refreshMv(view)
    assertMvCorrect(view, expected)
  }

  it("does not retry once the view's table holds another commit") {
    val (view, _) = create("moved", grouped)
    val path      = log(view).dataPath
    losing(view, times = Int.MaxValue)(sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('ler.moved' = 'true')")) {
      DetachedRows.lost(the[Exception] thrownBy refreshMv(view)) shouldBe true
    } shouldBe 1
    retries(view) shouldBe 0
  }
}
