package org.openivm.spark.parity

import org.openivm.spark.commands.{CommandConcurrencyInjection, MaterializedViewLifecycle}
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, RefreshPolicy, RefreshTypeCode, StagingCatalog}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

abstract class RefreshPolicyScenarios extends IvmParitySpecBase("refresh-policy") { self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash             = "c3e97ab4070c4c018aff2d0fc3a78f2a"
  private def id(name: String) = spark.sessionState.sqlParser.parseTableIdentifier(name)
  private def metadata(name: String): MvMetadata =
    MvCatalog.lookup(spark, id(name)).getOrElse(fail(s"Missing MV $name"))

  private def create(name: String, body: String, policy: String): Unit = {
    val properties = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash')"
    sql(s"CREATE MATERIALIZED VIEW $name $properties REFRESH POLICY $policy AS $body").collect()
  }

  private def changePolicy(name: String, policy: String): Unit =
    sql(s"ALTER MATERIALIZED VIEW $name SET REFRESH POLICY $policy").collect()

  private def checkPolicy(name: String, expected: RefreshPolicy): Unit = {
    metadata(name).refreshPolicy shouldBe expected
    val eligibility = sql(s"SHOW OPENIVM REFRESH ELIGIBILITY $name EXPECT QUERY HASH '$hash'").head()
    eligibility.getAs[String]("status") shouldBe "eligible"
    eligibility.getAs[String]("refresh_policy") shouldBe expected.sql
  }

  private def refresh(name: String, outcome: String): Unit = {
    val receipt = sql(s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$hash' IF EXISTS").head()
    receipt.getAs[String]("status") shouldBe "refreshed"
    receipt.getAs[String]("outcome") shouldBe outcome
    if (metadata(name).refreshPolicy == RefreshPolicy.Full) receipt.getAs[String]("reason") shouldBe "policy_full"
  }

  private def checkFullState(name: String, columns: String*): Unit = {
    val meta = metadata(name)
    meta.refreshType shouldBe RefreshTypeCode.FullRefresh
    meta.properties.get(MvMetadata.RefreshReasonKey) shouldBe Some("policy_full")
    meta.properties.get(MvMetadata.CompiledInitialLoadSqlKey) shouldBe None
    MvMetadata.anyCachedInitialLoadSql(meta.properties, meta.sourceSchemaFingerprint) shouldBe None
    meta.properties.keys should not contain "_ivm_grouped_window_input_v1"
    spark.read.format("delta").load(meta.location).columns.toSeq shouldBe columns
  }

  it("propagates changed public rows through incremental, full, then strict incremental maintenance") {
    val source = s"rp_${modeLabel}_dag_src"
    val first  = s"rp_${modeLabel}_dag_events"
    val middle = s"rp_${modeLabel}_dag_groups"
    val leaf   = s"rp_${modeLabel}_dag_total"
    sql(s"CREATE TABLE $source (id INT, k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 1, 20), (2, 1, 3), (3, 2, 7)")
    val events                       = s"SELECT id, k, v FROM $source WHERE v > 0"
    def groups(from: String): String = s"SELECT k, SUM(v) AS total FROM $from GROUP BY k"
    def grand(from: String): String  = s"SELECT SUM(total) AS grand FROM $from"
    val expectedGroups               = groups(s"($events) e")
    create(first, events, "INCREMENTAL")
    create(middle, groups(first), "FULL")
    create(leaf, grand(middle), "INCREMENTAL STRICT")
    checkPolicy(first, RefreshPolicy.Incremental)
    checkPolicy(middle, RefreshPolicy.Full)
    checkPolicy(leaf, RefreshPolicy.IncrementalStrict)
    checkFullState(middle, "k", "total")

    def checkChain(): Unit = {
      refresh(first, "incremental_executed")
      refresh(middle, "full_refresh_executed")
      refresh(leaf, "incremental_executed")
      assertMvCorrect(first, events)
      assertMvCorrect(middle, expectedGroups)
      assertMvCorrect(leaf, grand(s"($expectedGroups) g"))
      checkFullState(middle, "k", "total")
    }

    sql(s"INSERT INTO $source VALUES (4, 3, 100), (5, 1, 2)")
    checkChain()
    sql(s"UPDATE $source SET k = 2, v = 8 WHERE id = 1")
    sql(s"DELETE FROM $source WHERE id = 4")
    checkChain()

    for ((policy, id) <- Seq(RefreshPolicy.Incremental -> 6, RefreshPolicy.Full -> 7)) {
      // The middle commits a new physical layout while the leaf is behind; the
      // next leaf refresh must cross that boundary using its original watermark.
      sql(s"INSERT INTO $source VALUES ($id, 3, 7)")
      refresh(first, "incremental_executed")
      changePolicy(middle, policy.sql)
      checkPolicy(middle, policy)
      refresh(leaf, "incremental_executed")
      assertMvCorrect(middle, expectedGroups)
      assertMvCorrect(leaf, grand(s"($expectedGroups) g"))
      if (policy == RefreshPolicy.Full) checkFullState(middle, "k", "total")
    }
  }

  it("rejects ineligible CREATE and ALTER without publishing a target or changing the old policy") {
    val source = s"rp_${modeLabel}_ineligible_src"
    val view   = s"rp_${modeLabel}_ineligible"
    sql(s"CREATE TABLE $source (id INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (-3)")
    // Spark can evaluate reflect, but the native compiler cannot maintain it incrementally.
    val body = s"SELECT id, reflect('java.lang.Math', 'abs', id) AS v FROM $source"
    create(view, body, "FULL")
    val original = metadata(view)
    val version  = mvDataVersion(view)
    for (policy <- Seq("INCREMENTAL", "INCREMENTAL STRICT")) {
      val rejected = s"${view}_rejected"
      intercept[Exception](create(rejected, body, policy))
      MvCatalog.lookup(spark, id(rejected)) shouldBe None
      spark.catalog.tableExists(rejected) shouldBe false
      intercept[Exception](changePolicy(view, policy))
      metadata(view) shouldBe original
      mvDataVersion(view) shouldBe version
    }
    sql(s"INSERT INTO $source VALUES (-5)")
    if (modeLabel == "intercept")
      StagingCatalog.collectFor(spark, view, metadata(view).sourceTables) shouldBe empty
    refresh(view, "full_refresh_executed")
    assertMvCorrect(view, body)
  }

  it("refuses a replacement under STRICT, then replays the same batch with non-strict fallback") {
    val source = s"rp_${modeLabel}_fallback_src"
    val view   = s"rp_${modeLabel}_fallback"
    val body   = s"SELECT k, SUM(v) AS total FROM $source GROUP BY k"
    sql(s"CREATE TABLE $source (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 20), (1, 3)")
    create(view, body, "INCREMENTAL STRICT")
    sql(s"INSERT INTO $source VALUES (2, 4)")
    refresh(view, "incremental_executed")
    val original = metadata(view)
    val version  = mvDataVersion(view)
    // A CDF overwrite alone is now provable. An unrecognized property change invalidates that proof.
    if (modeLabel == "cdf")
      sql(s"ALTER TABLE $source SET TBLPROPERTIES ('source.contract'='changed')")
    sql(s"INSERT OVERWRITE TABLE $source VALUES (3, 100), (3, 8)")
    val failure = intercept[Exception](refreshMv(view))
    failure.getMessage.toUpperCase(java.util.Locale.ROOT) should include("STRICT")
    metadata(view) shouldBe original
    mvDataVersion(view) shouldBe version
    assertMvCorrect(view, "SELECT * FROM VALUES (1, 23L), (2, 4L) AS t(k, total)")
    changePolicy(view, "INCREMENTAL")
    mvDataVersion(view) shouldBe version
    checkPolicy(view, RefreshPolicy.Incremental)
    refresh(view, "full_refresh_executed")
    assertMvCorrect(view, body)
    sql(s"INSERT INTO $source VALUES (3, 1), (4, 4)")
    refresh(view, "incremental_executed")
    assertMvCorrect(view, body)
  }

  it("never runs source DML without staging when a dependent view's stored policy cannot be decoded") {
    val source = s"rp_${modeLabel}_badpolicy_src"
    val view   = s"rp_${modeLabel}_badpolicy"
    val body   = s"SELECT k, SUM(v) AS total FROM $source GROUP BY k"
    sql(s"CREATE TABLE $source (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 4), (2, 9)")
    create(view, body, "INCREMENTAL")
    val stored = metadata(view)
    MvCatalog.upsert(spark, stored.copy(properties = stored.properties + (MvMetadata.RefreshPolicyKey -> "SOMETIMES")))
    if (modeLabel == "intercept") {
      val failure = intercept[Exception](sql(s"INSERT INTO $source VALUES (1, 6)"))
      Iterator
        .iterate[Throwable](failure)(_.getCause)
        .takeWhile(_ != null)
        .exists(e =>
          String.valueOf(e.getMessage).contains("cannot decode the refresh policy of materialized view")
        ) shouldBe true
      spark.table(source).count() shouldBe 2
      MvCatalog.upsert(spark, stored)
      sql(s"INSERT INTO $source VALUES (1, 6)")
    } else {
      sql(s"INSERT INTO $source VALUES (1, 6)")
      MvCatalog.upsert(spark, stored)
    }
    refresh(view, "incremental_executed")
    assertMvCorrect(view, body)
  }

  itCdf("publishes the target version on pairwise policy changes before the next guarded refresh") {
    val policies =
      Seq(RefreshPolicy.Auto, RefreshPolicy.Incremental, RefreshPolicy.IncrementalStrict, RefreshPolicy.Full)
    val source = "rp_cdf_pairwise_src"
    val query  = s"SELECT k, SUM(v) AS total FROM $source GROUP BY k"
    sql(s"CREATE TABLE $source (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 1)")
    for ((pair, index) <- policies.combinations(2).zipWithIndex) {
      val view = s"rp_cdf_pairwise_$index"
      create(view, query, pair.head.sql)
      val target = metadata(view).properties(MvMetadata.TargetDeltaTableIdKey)
      for (next <- pair.reverse) {
        changePolicy(view, next.sql)
        checkPolicy(view, next)
        val published = metadata(view)
        published.properties(MvMetadata.TargetDeltaTableIdKey) shouldBe target
        published.lastVersion shouldBe mvDataVersion(view)
        sql(s"INSERT INTO $source VALUES (1, 2)")
        refresh(view, if (next == RefreshPolicy.Full) "full_refresh_executed" else "incremental_executed")
        assertMvCorrect(view, query)
      }
    }
  }

  it("rebuilds aggregate state in both directions and leaves repeated or failed policy changes retryable") {
    val source = s"rp_${modeLabel}_switch_src"
    val view   = s"rp_${modeLabel}_switch"
    val body   = s"SELECT k, SUM(v) AS total FROM $source GROUP BY k"
    sql(s"CREATE TABLE $source (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 4), (1, 7), (2, 9)")
    create(view, body, "FULL")
    for (policy <- Seq(RefreshPolicy.Incremental, RefreshPolicy.Full)) {
      val before   = metadata(view)
      val previous = mvDataVersion(view)
      sql(s"INSERT INTO $source VALUES (5, 13)")
      val failure =
        CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("policy retry")) {
          intercept[Exception](changePolicy(view, policy.sql))
        }
      Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).map(_.getMessage).toList should contain(
        "policy retry"
      )
      val restoredVersion = mvDataVersion(view)
      restoredVersion should be > previous
      metadata(view) shouldBe before.copy(lastVersion = restoredVersion)
      assertMvCorrect(view, s"SELECT k, total FROM delta.`${before.location}` VERSION AS OF $previous")

      changePolicy(view, policy.sql)
      checkPolicy(view, policy)
      val committed = metadata(view)
      val version   = mvDataVersion(view)
      changePolicy(view, policy.sql)
      metadata(view) shouldBe committed
      mvDataVersion(view) shouldBe version
      spark.table(view).columns.toSeq shouldBe Seq("k", "total")
      committed.properties(MvMetadata.TargetDeltaTableIdKey) shouldBe before.properties(
        MvMetadata.TargetDeltaTableIdKey
      )
      val full = policy == RefreshPolicy.Full
      if (full) checkFullState(view, "k", "total")
      else metadata(view).refreshType shouldBe RefreshTypeCode.AggregateGroup
      sql(s"UPDATE $source SET v = v + 2 WHERE k = 1")
      sql(s"INSERT INTO $source VALUES (3, 5)")
      refresh(view, if (full) "full_refresh_executed" else "incremental_executed")
      assertMvCorrect(view, body)
    }
  }
}
