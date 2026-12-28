package org.openivm.spark.parity

import org.openivm.spark.commands.{CommandConcurrencyInjection, MaterializedViewLifecycle}
import org.openivm.spark.common.{
  ChangeFeedMode,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  MvProjectionSource,
  RefreshPolicy,
  RefreshTypeCode
}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

/** Policy transitions for materialized views whose public view filters (HAVING) or limits (Top-K) the
  * backing table while incrementally maintained, and is a plain projection under FULL.
  */
abstract class RefreshPolicyLayoutScenarios extends IvmParitySpecBase("refresh-policy-layout") {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash             = "5b0d8e3f1c2a4e6f9a7b3c1d2e4f6a8b"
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

  private var frozenViews = 0

  /** Captures the current public rows, returning a query over the fixed copy. */
  private def frozen(view: String): String = {
    val rows = spark.table(view)
    frozenViews += 1
    val name = s"rpl_${modeLabel}_frozen_$frozenViews"
    spark.createDataFrame(java.util.Arrays.asList(rows.collect(): _*), rows.schema).createOrReplaceTempView(name)
    s"SELECT * FROM $name"
  }

  /** Checks the published layout: FULL is a plain projection of its exact result, incremental
    * maintenance keeps the unfiltered rows behind a filtered or limited public view.
    */
  private def checkLayout(view: String, incrementalType: Int, backingRows: String): Unit = {
    val meta = metadata(view)
    val full = meta.refreshPolicy == RefreshPolicy.Full
    meta.refreshType shouldBe (if (full) RefreshTypeCode.FullRefresh else incrementalType)
    if (full) {
      meta.backingViewSuffix shouldBe None
      meta.properties.get("_ivm_having_pred") shouldBe None
    }
    MvProjectionSource.isProjection(spark, view) shouldBe full
    val backing = spark.read.format("delta").load(meta.location).count()
    backing shouldBe sql(if (full) s"SELECT * FROM $view" else backingRows).count()
  }

  /** Changes the policy, asserting that readers keep the committed result while the backing is rewritten. */
  private def switch(view: String, policy: RefreshPolicy, body: String): Unit = {
    val before = frozen(view)
    CommandConcurrencyInjection.withBeforeRefreshFinalize(assertMvCorrect(view, before)) {
      changePolicy(view, policy.sql)
    }
    checkPolicy(view, policy)
    assertMvCorrect(view, body)
  }

  private def outcomeFor(view: String): String =
    if (metadata(view).refreshPolicy == RefreshPolicy.Full) "full_refresh_executed" else "incremental_executed"

  it("switches a HAVING view between FULL and incremental maintenance in place") {
    val source = s"rpl_${modeLabel}_having_src"
    val view   = s"rpl_${modeLabel}_having"
    val body   = s"SELECT k, SUM(v) AS total, COUNT(*) AS n FROM $source GROUP BY k HAVING SUM(v) > 10"
    val groups = s"SELECT DISTINCT k FROM $source"
    sql(s"CREATE TABLE $source (id INT, k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 1, 4), (2, 1, 9), (3, 2, 3), (4, 3, 20)")
    create(view, body, "FULL")
    checkLayout(view, RefreshTypeCode.AggregateHaving, groups)
    var next = 10
    for (policy <- Seq(RefreshPolicy.Incremental, RefreshPolicy.Full, RefreshPolicy.IncrementalStrict)) {
      sql(s"INSERT INTO $source VALUES ($next, 2, 9), (${next + 1}, 4, 2)")
      sql(s"UPDATE $source SET v = v - 6 WHERE k = 3")
      switch(view, policy, body)
      checkLayout(view, RefreshTypeCode.AggregateHaving, groups)
      sql(s"INSERT INTO $source VALUES (${next + 2}, 4, 30), (${next + 3}, 5, 1)")
      sql(s"DELETE FROM $source WHERE k = 1 AND v = 9")
      refresh(view, outcomeFor(view))
      assertMvCorrect(view, body)
      checkLayout(view, RefreshTypeCode.AggregateHaving, groups)
      next += 10
    }
  }

  it("preserves GROUP_RECOMPUTE HAVING when switching from FULL to incremental") {
    val source = s"rpl_${modeLabel}_distinct_src"
    val view   = s"rpl_${modeLabel}_distinct"
    val body   = s"SELECT k, COUNT(DISTINCT v) AS n FROM $source GROUP BY k HAVING COUNT(DISTINCT v) > 1"
    sql(s"CREATE TABLE $source (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 10), (1, 20), (2, 10), (2, NULL)")
    create(view, body, "FULL")
    switch(view, RefreshPolicy.Incremental, body)
    checkLayout(view, RefreshTypeCode.GroupRecompute, s"SELECT DISTINCT k FROM $source")
  }

  it("switches a Top-K LIMIT view between FULL and INCREMENTAL in place") {
    val source = s"rpl_${modeLabel}_topk_src"
    val view   = s"rpl_${modeLabel}_topk"
    val body   = s"SELECT id, amount FROM $source ORDER BY amount DESC, id LIMIT 3"
    sql(s"CREATE TABLE $source (id INT, amount INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 10), (2, 40), (3, 20), (4, 50), (5, 30)")
    create(view, body, "FULL")
    for ((policy, next) <- Seq(RefreshPolicy.Incremental -> 10, RefreshPolicy.Full -> 20)) {
      sql(s"INSERT INTO $source VALUES ($next, 45), (${next + 1}, 5)")
      switch(view, policy, body)
      checkLayout(view, RefreshTypeCode.SimpleProjection, s"SELECT * FROM $source")
      sql(s"DELETE FROM $source WHERE amount >= 45")
      sql(s"INSERT INTO $source VALUES (${next + 2}, 35)")
      refresh(view, outcomeFor(view))
      assertMvCorrect(view, body)
      checkLayout(view, RefreshTypeCode.SimpleProjection, s"SELECT * FROM $source")
    }
  }

  it("switches a Top-K OFFSET view through AUTO without applying the offset twice") {
    val source = s"rpl_${modeLabel}_offset_src"
    val view   = s"rpl_${modeLabel}_offset"
    val body =
      s"SELECT region, SUM(amount) AS total FROM $source GROUP BY region ORDER BY total DESC, region LIMIT 2 OFFSET 1"
    val groups = s"SELECT DISTINCT region FROM $source"
    sql(s"CREATE TABLE $source (region STRING, amount INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES ('a', 10), ('b', 70), ('c', 60), ('d', 50), ('e', 40)")
    create(view, body, "FULL")
    for (policy <- Seq(RefreshPolicy.Auto, RefreshPolicy.Full, RefreshPolicy.IncrementalStrict)) {
      sql(s"INSERT INTO $source VALUES ('a', 55), ('f', 1)")
      switch(view, policy, body)
      checkLayout(view, RefreshTypeCode.AggregateGroup, groups)
      sql(s"UPDATE $source SET amount = amount + 25 WHERE region = 'e'")
      refresh(view, outcomeFor(view))
      assertMvCorrect(view, body)
      checkLayout(view, RefreshTypeCode.AggregateGroup, groups)
    }
  }

  it("switches HAVING composed with Top-K OFFSET in both directions") {
    val source = s"rpl_${modeLabel}_both_src"
    val view   = s"rpl_${modeLabel}_both"
    val body = s"SELECT region, SUM(amount) AS total FROM $source GROUP BY region " +
      "HAVING SUM(amount) >= 30 ORDER BY total DESC, region LIMIT 2 OFFSET 1"
    val groups = s"SELECT DISTINCT region FROM $source"
    sql(s"CREATE TABLE $source (region STRING, amount INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES ('a', 10), ('b', 30), ('c', 40), ('d', 50), ('e', 35)")
    create(view, body, "FULL")
    for (policy <- Seq(RefreshPolicy.Incremental, RefreshPolicy.Full)) {
      sql(s"INSERT INTO $source VALUES ('a', 60), ('f', 5)")
      switch(view, policy, body)
      checkLayout(view, RefreshTypeCode.AggregateHaving, groups)
      sql(s"DELETE FROM $source WHERE region = 'd'")
      sql(s"INSERT INTO $source VALUES ('f', 70)")
      refresh(view, outcomeFor(view))
      assertMvCorrect(view, body)
      checkLayout(view, RefreshTypeCode.AggregateHaving, groups)
    }
  }

  it("returns HAVING and Top-K views created incremental to FULL and back") {
    val source = s"rpl_${modeLabel}_created_src"
    val having = s"rpl_${modeLabel}_created_having"
    val topK   = s"rpl_${modeLabel}_created_topk"
    val havingBody =
      s"SELECT region, SUM(amount) AS total FROM $source GROUP BY region HAVING SUM(amount) > 25"
    val topKBody = s"SELECT id, region, amount FROM $source ORDER BY amount DESC, id LIMIT 3 OFFSET 2"
    val cases = Seq(
      (having, havingBody, RefreshTypeCode.AggregateHaving, s"SELECT DISTINCT region FROM $source"),
      (topK, topKBody, RefreshTypeCode.SimpleProjection, s"SELECT * FROM $source")
    )
    sql(s"CREATE TABLE $source (id INT, region STRING, amount INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 'a', 10), (2, 'b', 30), (3, 'c', 20), (4, 'a', 25), (5, 'd', 40)")
    create(having, havingBody, "INCREMENTAL")
    create(topK, topKBody, "INCREMENTAL")
    var next = 10
    for (policy <- Seq(RefreshPolicy.Full, RefreshPolicy.Incremental)) {
      sql(s"INSERT INTO $source VALUES ($next, 'c', 15), (${next + 1}, 'e', 50)")
      for ((view, body, refreshType, backing) <- cases) {
        switch(view, policy, body)
        checkLayout(view, refreshType, backing)
      }
      sql(s"UPDATE $source SET amount = amount - 20 WHERE region = 'd'")
      sql(s"INSERT INTO $source VALUES (${next + 2}, 'b', 3)")
      for ((view, body, refreshType, backing) <- cases) {
        refresh(view, outcomeFor(view))
        assertMvCorrect(view, body)
        checkLayout(view, refreshType, backing)
      }
      next += 10
    }
  }

  it("restores the committed public view when either direction fails, then converges on retry") {
    val source = s"rpl_${modeLabel}_retry_src"
    val having = s"rpl_${modeLabel}_retry_having"
    val topK   = s"rpl_${modeLabel}_retry_topk"
    val havingBody =
      s"SELECT region, SUM(amount) AS total FROM $source GROUP BY region HAVING SUM(amount) > 25"
    val topKBody = s"SELECT id, region, amount FROM $source ORDER BY amount DESC, id LIMIT 2 OFFSET 1"
    sql(s"CREATE TABLE $source (id INT, region STRING, amount INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 'a', 10), (2, 'b', 30), (3, 'c', 20), (4, 'a', 25), (5, 'd', 40)")
    create(having, havingBody, "FULL")
    create(topK, topKBody, "INCREMENTAL")
    var next = 10
    for ((view, body) <- Seq(having -> havingBody, topK -> topKBody); round <- 0 until 2) {
      val policy     = if (metadata(view).refreshPolicy == RefreshPolicy.Full) "INCREMENTAL" else "FULL"
      val original   = metadata(view)
      val previous   = mvDataVersion(view)
      val projection = MvProjectionSource.isProjection(spark, view)
      sql(s"INSERT INTO $source VALUES ($next, 'c', 45), (${next + 1}, 'e', 7)")
      val before = frozen(view)
      val failure = CommandConcurrencyInjection.withBeforeRefreshFinalize {
        assertMvCorrect(view, before)
        throw new IllegalStateException("layout retry")
      } {
        intercept[Exception](changePolicy(view, policy))
      }
      Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).map(_.getMessage).toList should contain(
        "layout retry"
      )
      val restored = mvDataVersion(view)
      restored should be > previous
      metadata(view) shouldBe original.copy(lastVersion = restored)
      MvProjectionSource.isProjection(spark, view) shouldBe projection
      assertMvCorrect(view, before)

      switch(view, RefreshPolicy.fromSql(policy), body)
      sql(s"UPDATE $source SET amount = amount + 1 WHERE region = 'b'")
      refresh(view, outcomeFor(view))
      assertMvCorrect(view, body)
      next += 10
    }
  }

  it("keeps an incremental downstream exact while a HAVING upstream changes layout") {
    val source = s"rpl_${modeLabel}_down_having_src"
    val middle = s"rpl_${modeLabel}_down_having"
    val leaf   = s"rpl_${modeLabel}_down_having_total"
    val body   = s"SELECT k, SUM(v) AS total FROM $source GROUP BY k HAVING SUM(v) > 10"
    val grand  = s"SELECT SUM(total) AS grand, COUNT(*) AS n FROM ($body) g"
    sql(s"CREATE TABLE $source (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 4), (1, 9), (2, 3), (3, 20)")
    create(middle, body, "FULL")
    create(leaf, s"SELECT SUM(total) AS grand, COUNT(*) AS n FROM $middle", "INCREMENTAL")
    val boundary = if (changeFeedMode == ChangeFeedMode.Cdf) "full_refresh_executed" else "incremental_executed"
    for (policy <- Seq(RefreshPolicy.Incremental, RefreshPolicy.Full, RefreshPolicy.Incremental)) {
      sql(s"INSERT INTO $source VALUES (2, 9), (4, 2)")
      switch(middle, policy, body)
      refresh(leaf, boundary)
      assertMvCorrect(leaf, grand)
      sql(s"INSERT INTO $source VALUES (4, 30), (5, 1)")
      sql(s"UPDATE $source SET v = v - 15 WHERE k = 3")
      refresh(middle, outcomeFor(middle))
      refresh(leaf, "incremental_executed")
      assertMvCorrect(middle, body)
      assertMvCorrect(leaf, grand)
      sql(s"UPDATE $source SET v = v + 15 WHERE k = 3")
      sql(s"DELETE FROM $source WHERE k = 4")
      refresh(middle, outcomeFor(middle))
      refresh(leaf, "incremental_executed")
      assertMvCorrect(leaf, grand)
    }
    metadata(leaf).refreshType shouldBe RefreshTypeCode.SimpleAggregate
  }

  it("keeps an incremental downstream exact while a Top-K upstream changes layout") {
    val source = s"rpl_${modeLabel}_down_topk_src"
    val middle = s"rpl_${modeLabel}_down_topk"
    val leaf   = s"rpl_${modeLabel}_down_topk_total"
    val body   = s"SELECT id, amount FROM $source ORDER BY amount DESC, id LIMIT 3 OFFSET 1"
    val total  = s"SELECT SUM(amount) AS total, COUNT(*) AS n FROM ($body) t"
    sql(s"CREATE TABLE $source (id INT, amount INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 10), (2, 40), (3, 20), (4, 50), (5, 30)")
    create(middle, body, "FULL")
    create(leaf, s"SELECT SUM(amount) AS total, COUNT(*) AS n FROM $middle", "INCREMENTAL")
    var next = 10
    for (policy <- Seq(RefreshPolicy.Incremental, RefreshPolicy.Full, RefreshPolicy.Incremental)) {
      val recomputes = changeFeedMode == ChangeFeedMode.Intercept && policy != RefreshPolicy.Full
      val boundary   = recomputes || changeFeedMode == ChangeFeedMode.Cdf
      sql(s"INSERT INTO $source VALUES ($next, 45), (${next + 1}, 5)")
      switch(middle, policy, body)
      refresh(leaf, if (boundary) "full_refresh_executed" else "incremental_executed")
      assertMvCorrect(leaf, total)
      sql(s"DELETE FROM $source WHERE amount >= 45")
      sql(s"INSERT INTO $source VALUES (${next + 2}, 35)")
      refresh(middle, outcomeFor(middle))
      refresh(leaf, if (recomputes) "full_refresh_executed" else "incremental_executed")
      assertMvCorrect(middle, body)
      assertMvCorrect(leaf, total)
      next += 10
    }
    metadata(leaf).refreshType shouldBe RefreshTypeCode.SimpleAggregate
  }

  it("still refuses STRICT for a Top-K that cannot be maintained and leaves the view untouched") {
    val source = s"rpl_${modeLabel}_strict_src"
    val view   = s"rpl_${modeLabel}_strict"
    val body   = s"SELECT id FROM $source ORDER BY amount DESC LIMIT 2"
    sql(s"CREATE TABLE $source (id INT, amount INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 10), (2, 30), (3, 20)")
    create(view, body, "FULL")
    val original = metadata(view)
    val version  = mvDataVersion(view)
    for (policy <- Seq("INCREMENTAL", "INCREMENTAL STRICT")) {
      intercept[Exception](changePolicy(view, policy))
      metadata(view) shouldBe original
      mvDataVersion(view) shouldBe version
      MvProjectionSource.isProjection(spark, view) shouldBe true
      assertMvCorrect(view, body)
    }
    sql(s"INSERT INTO $source VALUES (4, 40)")
    changePolicy(view, "AUTO")
    checkPolicy(view, RefreshPolicy.Auto)
    metadata(view).refreshType shouldBe RefreshTypeCode.FullRefresh
    assertMvCorrect(view, body)
    sql(s"INSERT INTO $source VALUES (5, 25)")
    refresh(view, "full_refresh_executed")
    assertMvCorrect(view, body)
  }
}
