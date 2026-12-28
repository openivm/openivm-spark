package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, RefreshProfileCatalog, StagingCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

import scala.util.Try

/** Another writer commits to a view's target after its refresh recorded the downstream changes and before
  * it published. The refresh must withdraw those changes instead of publishing a head they do not describe.
  */
class LatePublicationSpec extends IvmParitySpecBase("late-publication") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"         -> "UTC",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true",
    "spark.sql.catalogImplementation"    -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" ->
      s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private def meta(mv: String): MvMetadata = MvCatalog.lookup(spark, TableIdentifier(mv)).get
  private def pending(mv: String): Int = {
    val m = meta(mv)
    StagingCatalog.collectFor(spark, mv, m.sourceTables, m.sourceWatermarks).size
  }
  private def receipts(mv: String): Int =
    RefreshProfileCatalog
      .scanAll(spark)
      .count(s => s.viewName.split('.').last == mv && s.stepName == RefreshEvidence.StepName)
  private def refresh(mv: String): Try[String] =
    Try(sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome"))
  private def create(mv: String, policy: String, body: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $body"
    )
  private def bag(a: String, b: String): (Long, Long) = {
    val x = sql(a)
    val y = sql(b)
    (x.exceptAll(y).count(), y.exceptAll(x).count())
  }

  private final class Fixture(prefix: String) {
    val items  = s"${prefix}_items"
    val labels = s"${prefix}_labels"
    val parent = s"${prefix}_parent"
    val child  = s"${prefix}_child"
    val body   = s"SELECT f.id, d.label FROM $items f LEFT JOIN $labels d ON f.id=d.id"
  }

  private def fixture(prefix: String, policy: String): Fixture = {
    val f = new Fixture(prefix)
    sql(s"CREATE TABLE ${f.items} (id INT) USING DELTA")
    sql(s"CREATE TABLE ${f.labels} (id INT, label STRING) USING DELTA")
    sql(s"INSERT INTO ${f.items} VALUES (1),(1),(2)")
    create(f.parent, policy, f.body)
    create(f.child, policy, s"SELECT id, label FROM ${f.parent}")
    sql(s"INSERT INTO ${f.labels} VALUES (1,'a')")
    f
  }

  Seq("lps" -> "INCREMENTAL STRICT", "lpa" -> "AUTO").foreach { case (prefix, policy) =>
    it(s"withdraws a $policy refresh's downstream changes when its target is restored before publication") {
      val f      = fixture(prefix, policy)
      val before = meta(f.parent)
      val r0     = receipts(f.parent)
      val child0 = mvDataVersion(f.child)
      var atHook = -1
      val outcome = CommandConcurrencyInjection.withBeforeRefreshPublication {
        atHook = pending(f.child)
        spark
          .newSession()
          .sql(s"RESTORE TABLE delta.`${before.location}` TO VERSION AS OF ${before.lastVersion}")
          .collect()
      }(refresh(f.parent))
      atHook shouldBe 1
      val failure = Iterator.iterate(outcome.failed.get)(_.getCause).takeWhile(_ != null).map(_.getMessage)
      failure.mkString(" <- ") should include("committed by another writer")
      meta(f.parent).lastVersion shouldBe before.lastVersion
      receipts(f.parent) shouldBe r0
      pending(f.child) shouldBe 0

      // The child cannot read the withdrawn change, so it still matches its upstream.
      refresh(f.child)
      mvDataVersion(f.child) shouldBe child0
      bag(s"SELECT id, label FROM ${f.parent}", s"SELECT id, label FROM ${f.child}") shouldBe ((0L, 0L))

      restartSpark(extraSparkConf)
      // The target is back at its recorded version, so the stopped refresh's input is still pending.
      refresh(f.parent).get shouldBe "incremental_executed"
      refresh(f.child).get shouldBe "incremental_executed"
      pending(f.child) shouldBe 0
      bag(f.body, s"SELECT id, label FROM ${f.parent}") shouldBe ((0L, 0L))
      bag(f.body, s"SELECT id, label FROM ${f.child}") shouldBe ((0L, 0L))
    }
  }

  it("publishes a refresh across another writer's property change to its target") {
    val f      = fixture("lpm", "AUTO")
    val before = meta(f.parent)
    val outcome = CommandConcurrencyInjection.withBeforeRefreshPublication {
      spark
        .newSession()
        .sql(
          s"ALTER TABLE delta.`${before.location}` SET TBLPROPERTIES " +
            "('delta.deletedFileRetentionDuration'='interval 14 days')"
        )
        .collect()
    }(refresh(f.parent))
    outcome.get shouldBe "incremental_executed"
    meta(f.parent).lastVersion shouldBe mvDataVersion(f.parent)
    refresh(f.child).get shouldBe "incremental_executed"
    bag(f.body, s"SELECT id, label FROM ${f.parent}") shouldBe ((0L, 0L))
    bag(f.body, s"SELECT id, label FROM ${f.child}") shouldBe ((0L, 0L))
  }
}
