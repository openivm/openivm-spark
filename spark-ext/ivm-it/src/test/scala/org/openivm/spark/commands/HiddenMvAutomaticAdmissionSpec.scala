package org.openivm.spark.commands

import java.time.Instant
import java.util.concurrent.{Callable, CountDownLatch, FutureTask, TimeUnit}

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, RefreshTypeCode, RewriteLineage}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class HiddenMvAutomaticAdmissionSpec extends IvmParitySpecBase("hidden-mv-auto-admission") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ Map(
      FeatureGate.ProfileRefreshKey               -> "true",
      FeatureGate.HiddenMvAutoAdmissionEnabledKey -> "true"
    )

  private val target = TableIdentifier("hmaa_parent", Some("default"))
  private val body = "WITH core AS (SELECT l.id, l.amount + r.adjustment AS total " +
    "FROM hmaa_left l JOIN hmaa_right r ON l.id = r.id) " +
    "SELECT total, current_timestamp() AS tick FROM core"
  private val create = "CREATE MATERIALIZED VIEW default.hmaa_parent " +
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='${RewriteLineage.sha256Utf8(body)}') " +
    s"REFRESH POLICY INCREMENTAL STRICT AS $body"

  private def metadata = MvCatalog.lookupStored(spark, target).get

  private def equalAt(at: Instant): Unit = {
    val actual   = spark.table("default.hmaa_parent")
    val expected = spark.sql(body.replace("current_timestamp()", s"TIMESTAMP '${at.toString}'"))
    assert(actual.exceptAll(expected).count() == 0L)
    assert(expected.exceptAll(actual).count() == 0L)
  }

  it("reserves only an admitted public pair and retries the same clock and input cut") {
    sql(
      "CREATE TABLE hmaa_left (id INT, amount BIGINT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    sql(
      "CREATE TABLE hmaa_right (id INT, adjustment BIGINT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    sql("INSERT INTO hmaa_left VALUES (1, 10), (2, 20)")
    sql("INSERT INTO hmaa_right VALUES (1, 1), (2, 2)")
    spark.conf.set(DeltaInputPlan.RequireScope, "true")
    try intercept[DeltaInputScopeRequiredException](sql(create))
    finally spark.conf.unset(DeltaInputPlan.RequireScope)
    val path = MvCommandHelper.mvLocation(spark, target)
    assert(ReservedCreate.loadUnmanagedDiscovery(spark, path).isEmpty)

    val first  = Instant.parse("2025-01-01T00:00:00Z")
    val second = Instant.parse("2025-01-02T00:00:00Z")
    EvaluationClock.withFixedClock(first)(sql(create))
    val before = metadata
    assert(HiddenMvAdmission.automatic(before), before.properties.toString)
    assert(before.refreshType == RefreshTypeCode.ClockWindowRecompute)
    equalAt(first)
    spark.conf.set(FeatureGate.HiddenMvAutoAdmissionEnabledKey, "false")
    assert(!FeatureGate.hiddenMvAutoAdmissionEnabled(spark))
    val pair    = HiddenMvRetirement.target(spark, before).pair
    val key     = RewriteLineage.sha256Utf8(s"auto-hidden-core-v1:${before.lastVersion}")
    val hash    = before.properties(MaterializedViewLifecycle.QueryHashKey)
    val tableId = before.properties(MvMetadata.TargetDeltaTableIdKey)
    def guarded(h: String, id: String) =
      RefreshMaterializedViewCommand(target, expectedQueryHash = Some(h), expectedTableId = Some(id)).run(spark)
    intercept[IllegalStateException](guarded("not-the-query", tableId))
    intercept[IllegalStateException](guarded(hash, "not-the-table"))
    intercept[IllegalArgumentException](RefreshMaterializedViewCommand(target, full = true).run(spark))
    spark.conf.set("spark.databricks.delta.write.txnAppId", "not-an-ivm-writer")
    try intercept[IllegalStateException](sql("REFRESH MATERIALIZED VIEW default.hmaa_parent"))
    finally spark.conf.unset("spark.databricks.delta.write.txnAppId")
    assert(ReservedCreate.recoverInput(spark, pair, key).isEmpty)
    assert(metadata == before)

    sql("UPDATE hmaa_left SET amount = 42 WHERE id = 1")
    val stopped = intercept[RuntimeException] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("paired child stopped")) {
        EvaluationClock.withFixedClock(second)(sql("REFRESH MATERIALIZED VIEW default.hmaa_parent"))
      }
    }
    assert(
      Iterator
        .iterate[Throwable](stopped)(_.getCause)
        .takeWhile(_ != null)
        .exists(_.getMessage == "paired child stopped")
    )
    val reserved = ReservedCreate.recoverInput(spark, pair, key).get
    EvaluationClock.withFixedClock(second.plusSeconds(60))(sql("REFRESH MATERIALIZED VIEW default.hmaa_parent"))
    assert(ReservedCreate.recoverInput(spark, pair, key).contains(reserved))
    assert(metadata.lastVersion == before.lastVersion + 1L)
    equalAt(second)

    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    def worker() = new FutureTask[Unit](new Callable[Unit] {
      override def call(): Unit = {
        RefreshMaterializedViewCommand(target).run(spark)
        ()
      }
    })
    val firstJob     = worker()
    val secondJob    = worker()
    val firstThread  = new Thread(firstJob, "auto-pair-first")
    val secondThread = new Thread(secondJob, "auto-pair-second")
    val version      = metadata.lastVersion
    CommandConcurrencyInjection.withBeforeRefreshFinalize {
      if (Thread.currentThread() eq firstThread) {
        entered.countDown()
        require(release.await(30L, TimeUnit.SECONDS), "Pair owner was not released")
      }
    } {
      try {
        firstThread.start()
        assert(entered.await(30L, TimeUnit.SECONDS))
        secondThread.start()
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L)
        while (
          !RefreshMutex.hasQueuedThread(MvCommandHelper.metaName(target), secondThread) &&
          !secondJob.isDone && System.nanoTime() < deadline
        ) Thread.sleep(10L)
        assert(RefreshMutex.hasQueuedThread(MvCommandHelper.metaName(target), secondThread))
        release.countDown()
        firstJob.get(120L, TimeUnit.SECONDS)
        secondJob.get(120L, TimeUnit.SECONDS)
      } finally {
        release.countDown()
        firstJob.cancel(true)
        secondJob.cancel(true)
        firstThread.join(30000L)
        secondThread.join(30000L)
      }
    }
    assert(metadata.lastVersion == version + 2L)
  }

  it("leaves unclocked CREATE and REFRESH unpaired") {
    sql("CREATE TABLE hmaa_plain (id INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql("INSERT INTO hmaa_plain VALUES (1)")
    sql("CREATE MATERIALIZED VIEW default.hmaa_plain_mv REFRESH POLICY INCREMENTAL STRICT AS SELECT id FROM hmaa_plain")
    sql("INSERT INTO hmaa_plain VALUES (2), (2)")
    sql("REFRESH MATERIALIZED VIEW default.hmaa_plain_mv")
    val id = TableIdentifier("hmaa_plain_mv", Some("default"))
    assert(!MvCatalog.lookupStored(spark, id).get.properties.contains(HiddenMvParent.PairKey))
    val actual   = spark.table("default.hmaa_plain_mv")
    val expected = spark.table("hmaa_plain")
    assert(actual.exceptAll(expected).count() == 0L)
    assert(expected.exceptAll(actual).count() == 0L)
  }

  it("leaves a clocked maintained aggregate on the existing public path") {
    sql(
      "CREATE TABLE hmaa_kept (id INT, kind STRING, amount BIGINT) USING DELTA " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    sql("INSERT INTO hmaa_kept VALUES (1, 'a', 10), (2, 'b', 20)")
    val name = TableIdentifier("hmaa_kept_mv", Some("default"))
    val query =
      "WITH params AS (SELECT current_timestamp() AS as_of), " +
        "core AS (SELECT kind, MAX(amount) AS max_amount, COUNT(*) AS n FROM hmaa_kept GROUP BY kind) " +
        "SELECT c.kind, c.max_amount, c.n, p.as_of FROM core c CROSS JOIN params p"
    val statement = s"CREATE MATERIALIZED VIEW default.hmaa_kept_mv REFRESH POLICY INCREMENTAL STRICT AS $query"
    val first     = Instant.parse("2025-01-01T00:00:00Z")
    val second    = Instant.parse("2025-01-02T00:00:00Z")

    def assertAt(at: Instant): Unit = {
      val actual   = spark.table("default.hmaa_kept_mv")
      val expected = spark.sql(query.replace("current_timestamp()", s"TIMESTAMP '${at.toString}'"))
      assert(actual.exceptAll(expected).count() == 0L)
      assert(expected.exceptAll(actual).count() == 0L)
    }

    EvaluationClock.withFixedClock(first)(sql(statement))
    val meta = MvCatalog.lookupStored(spark, name).get
    assert(meta.refreshType == RefreshTypeCode.ClockWindowRecompute)
    assert(!HiddenMvAdmission.automatic(meta))
    assertAt(first)

    sql("INSERT INTO hmaa_kept VALUES (3, 'a', 42)")
    EvaluationClock.withFixedClock(second)(sql("REFRESH MATERIALIZED VIEW default.hmaa_kept_mv"))
    assertAt(second)
  }
}
