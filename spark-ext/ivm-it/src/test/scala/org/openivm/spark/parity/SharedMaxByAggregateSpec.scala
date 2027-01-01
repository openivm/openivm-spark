package org.openivm.spark.parity

import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.openivm.spark.commands.Incrementalization
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.optimizer.SharedMaxByAggregateRule
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParitySpecBase}

class SharedMaxByAggregateSpec extends IvmParitySpecBase("shared-max-by-aggregate") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(
      FeatureGate.ProfileRefreshKey                            -> "true",
      SharedMaxByAggregateRule.StoredWinnersEnabledKey         -> "true",
      "spark.openivm.refresh.terminalCurrentDiffMerge.enabled" -> "true",
      "spark.openivm.stateSync.async.enabled"                  -> "false"
    )

  it("repairs keyed MAX_BY winners and preserves independent filters, missing matches, and NULL join keys") {
    sql(
      "CREATE TABLE max_by_events (id STRING, sequence INT, physical INT, logical INT) USING DELTA PARTITIONED BY (physical)"
    )
    sql("""INSERT INTO max_by_events VALUES
          |(' a ', 1, 4, 8), ('a', 2, 0, 16), ('a', 3, 0, NULL), ('b', 4, 0, 0),
          |(NULL, 1, 2, 4), ('c', 1, NULL, 0), ('g', 1, 20, NULL)""".stripMargin)
    val query =
      """WITH candidates AS (
        |  SELECT trim(id) AS key, sequence, physical, logical FROM max_by_events
        |), base AS (
        |  SELECT key, max_by(named_struct('sequence', sequence, 'latest_physical', physical, 'latest_logical', logical),
        |    named_struct('seq', sequence)) AS winner FROM candidates GROUP BY key
        |), physical AS (
        |  SELECT key, max_by(named_struct('physical', physical, 'sequence', sequence), named_struct('seq', sequence)) AS winner FROM candidates
        |  WHERE physical > 0 GROUP BY key
        |), logical AS (
        |  SELECT key, max_by(named_struct('logical', logical, 'sequence', sequence), named_struct('seq', sequence)) AS winner FROM candidates
        |  WHERE coalesce(logical, 0) > 0 GROUP BY key
        |)
        |SELECT b.key, b.winner.sequence, b.winner.latest_physical, b.winner.latest_logical,
        |       p.winner.physical AS physical, p.winner.sequence AS physical_sequence,
        |       l.winner.logical AS logical, l.winner.sequence AS logical_sequence
        |FROM base b LEFT JOIN physical p ON b.key = p.key LEFT JOIN logical l ON b.key = l.key""".stripMargin
    val fullPlan = sql(query).queryExecution.optimizedPlan
    fullPlan.treeString.linesIterator.count(_.contains("Join LeftOuter")) shouldBe 2
    val scans = fullPlan.collect { case scan: LogicalRelation => scan }
    scans.size shouldBe 3
    scans.tail.exists(scan => !scan.sameResult(scans.head)) shouldBe true
    val signed = sql("""SELECT * FROM VALUES
      |(' a ', 2, 0, 16, -1), ('z', 1, 3, 5, -1), (NULL, 1, 2, 4, 1)
      |AS delta(id, sequence, physical, logical, openivm_multiplicity)""".stripMargin)
    var eligibility = ""
    val (keys, current) = SharedMaxByAggregateRule
      .keyedRecompute(spark, query, spark.table("max_by_events"), signed, reason => eligibility = reason)
      .getOrElse(fail("expected single-source keyed MAX_BY repair"))
    eligibility shouldBe "applied"
    SharedMaxByAggregateRule.keyedRecompute(spark, query, signed, signed, reason => eligibility = reason) shouldBe empty
    eligibility shouldBe "source_relation"
    keys.collect().map(_.getString(0)).toSet shouldBe Set("a", "z", null)
    val expectedCurrent = sql(query).filter("key = 'a' OR key IS NULL").collect().toSeq
    current.collect().toSeq should contain theSameElementsAs expectedCurrent
    val differentFilters = query.replace(
      "AS winner FROM candidates GROUP BY key",
      "AS winner FROM candidates WHERE sequence >= 2 GROUP BY key"
    )
    val (_, filteredCurrent) = SharedMaxByAggregateRule
      .keyedRecompute(spark, differentFilters, spark.table("max_by_events"), signed, reason => eligibility = reason)
      .getOrElse(fail(s"expected keyed MAX_BY repair with independent filters, got $eligibility"))
    eligibility shouldBe "applied"
    val expectedFiltered = sql(differentFilters).filter("key = 'a' OR key IS NULL").collect().toSeq
    filteredCurrent.collect().toSeq should contain theSameElementsAs expectedFiltered
    // g has an older optional winner but does not yet satisfy the base filter.
    sql(s"CREATE TABLE saved_max_by USING DELTA AS $differentFilters")
    val appended = sql("""SELECT * FROM VALUES
      |('a', 1, 0, 27), ('b', 1, 25, 30), ('x', 2, 3, 5), ('x', 2, 3, 5), (NULL, 2, 9, 9), ('w', 1, 4, 8), ('g', 2, 0, NULL)
      |AS delta(id, sequence, physical, logical)""".stripMargin)
    sql(
      "INSERT INTO max_by_events VALUES ('a', 1, 0, 27), ('b', 1, 25, 30), ('x', 2, 3, 5), ('x', 2, 3, 5), (NULL, 2, 9, 9), ('w', 1, 4, 8), ('g', 2, 0, NULL)"
    )
    val scalarRank = differentFilters.replace("named_struct('seq', sequence)", "sequence")
    // The native refresh SQL can project new names for the driving key
    // and both winners before joining the next aggregate.
    val renamed = differentFilters.take(differentFilters.indexOf("SELECT b.key")) +
      """SELECT j.driving_key AS key, j.latest.sequence, j.latest.latest_physical, j.latest.latest_logical,
        |       j.picked.physical AS physical, j.picked.sequence AS physical_sequence,
        |       l.winner.logical AS logical, l.winner.sequence AS logical_sequence
        |FROM (SELECT b.key AS driving_key, b.winner AS latest, p.winner AS picked
        |      FROM base b LEFT JOIN physical p ON b.key = p.key) j
        |LEFT JOIN logical l ON j.driving_key = l.key""".stripMargin
    val computed = renamed.replace("b.key AS driving_key", "upper(b.key) AS driving_key")
    SharedMaxByAggregateRule.keyedRecompute(spark, computed, spark.table("max_by_events"), signed) shouldBe empty
    for (appendQuery <- Seq(differentFilters, scalarRank, renamed)) {
      var repaired = Option.empty[Boolean]
      val (appendKeys, appendRows) = SharedMaxByAggregateRule
        .keyedRecompute(
          spark,
          appendQuery,
          spark.table("max_by_events"),
          appended,
          saved = Some(spark.table("saved_max_by")),
          onStoredWinners = ambiguous => repaired = Some(ambiguous),
          allowKeyedRecompute = false
        )
        .getOrElse(fail("expected stored-winner MAX_BY repair"))
      repaired shouldBe Some(true)
      appendKeys.collect().map(_.getString(0)).toSet shouldBe Set("a", "b", "x", "w", "g", null)
      val expectedAppend = sql(appendQuery).filter("key IN ('a', 'b', 'x', 'w', 'g') OR key IS NULL").collect().toSeq
      appendRows.collect().toSeq should contain theSameElementsAs expectedAppend
    }

    sql("DELETE FROM max_by_events WHERE sequence = 2")
    sql("INSERT INTO max_by_events VALUES ('a', 4, 32, NULL), ('b', 2, NULL, 16), (NULL, 2, 9, 9)")
    val previousSource = sql("SELECT * FROM max_by_events VERSION AS OF 1")
    SharedMaxByAggregateRule.keyedRecompute(
      spark,
      query,
      previousSource,
      signed,
      reason => eligibility = reason
    ) shouldBe empty
    eligibility shouldBe "source_relation"
    sql(query).queryExecution.optimizedPlan.treeString.linesIterator.count(_.contains("Join LeftOuter")) shouldBe 2

    // Both terminal strategies can recognize this append. The keyed repair must win.
    val hash = "0123456789abcdef0123456789abcdef"
    sql(s"""CREATE MATERIALIZED VIEW current_max_by
      |TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')
      |REFRESH POLICY INCREMENTAL AS $query""".stripMargin)
    sql("INSERT INTO max_by_events VALUES ('a', 5, 64, 32), ('b', 1, 16, NULL)")
    val result = sql(s"REFRESH MATERIALIZED VIEW current_max_by EXPECT QUERY HASH '$hash' IF EXISTS").head()
    result.getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect("current_max_by", query)
    val steps = RefreshProfileCatalog.scanAll(spark).map(_.stepName).toSet
    steps should contain("max_by_stored_winners")
    steps should not contain "terminal_current_diff_merge"
  }

  it("rejects a query without MAX_BY before optimizing it") {
    sql("CREATE TABLE plain_groups USING DELTA AS SELECT id % 3 AS key, id AS value FROM range(9)")
    val optimized = new java.util.concurrent.atomic.AtomicInteger()
    val counting =
      new org.apache.spark.sql.catalyst.rules.Rule[org.apache.spark.sql.catalyst.plans.logical.LogicalPlan] {
        def apply(
            plan: org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
        ): org.apache.spark.sql.catalyst.plans.logical.LogicalPlan = {
          optimized.incrementAndGet()
          plan
        }
      }
    val source = spark.table("plain_groups")
    val signed = sql("SELECT * FROM VALUES (1, 9, 1) AS delta(key, value, openivm_multiplicity)")
    val grouped =
      "SELECT a.key, a.n, m.total FROM (SELECT key, count(DISTINCT value) AS n FROM plain_groups GROUP BY key) a " +
        "LEFT JOIN (SELECT key, sum(value) AS total FROM plain_groups GROUP BY key) m ON a.key = m.key"
    val winner  = "SELECT key, max_by(value, value) AS top, count(*) AS n FROM plain_groups GROUP BY key"
    val earlier = spark.experimental.extraOptimizations
    spark.experimental.extraOptimizations = earlier :+ counting
    try {
      var eligibility = ""
      SharedMaxByAggregateRule.keyedRecompute(
        spark,
        grouped,
        source,
        signed,
        reason => eligibility = reason
      ) shouldBe empty
      eligibility shouldBe "winner_shape"
      optimized.get() shouldBe 0
      // A MAX_BY of another shape is still told apart on its optimized plan.
      SharedMaxByAggregateRule.keyedRecompute(
        spark,
        winner,
        source,
        signed,
        reason => eligibility = reason
      ) shouldBe empty
      eligibility shouldBe "output_projection"
      optimized.get() should be > 0
    } finally spark.experimental.extraOptimizations = earlier
  }
}

class SharedMaxByAggregateCdfSpec extends IvmParitySpecBase("shared-max-by-cdf") with CdfMode {
  override protected def sparkMaster: String = "local[2]"
  override protected def extraSparkConf: Map[String, String] = super.extraSparkConf ++ Map(
    "spark.sql.shuffle.partitions"                           -> "4",
    FeatureGate.ProfileRefreshKey                            -> "true",
    SharedMaxByAggregateRule.StoredWinnersEnabledKey         -> "true",
    SharedMaxByAggregateRule.KeyedRecomputeEnabledKey        -> "true",
    "spark.openivm.refresh.terminalCurrentDiffMerge.enabled" -> "true"
  )
  it("initializes independent filtered winners from one scan without matching NULL join keys") {
    sql("CREATE TABLE max_by_initial (k STRING, t INT, v INT, tag INT) USING DELTA")
    sql("""INSERT INTO max_by_initial VALUES
          | ('A',4,10,1),('a',1,5,2),('a',2,3,2),('b',NULL,4,1),
          | ('c',3,6,2),('d',2,9,0),(NULL,2,1,1),(NULL,3,2,2)""".stripMargin)
    val query =
      """WITH src AS (SELECT lower(k) AS id, t, v, tag FROM max_by_initial),
        | base AS (SELECT id, max_by(named_struct('t',t,'v',v),struct(t,v)) AS w FROM src GROUP BY id),
        | a AS (SELECT id, max_by(named_struct('t',t,'v',v),struct(t,v)) AS w FROM src WHERE tag=1 GROUP BY id),
        | b AS (SELECT id, max_by(named_struct('t',t,'v',v),struct(t,v)) AS w FROM src WHERE tag=2 GROUP BY id)
        | SELECT m.id, m.w.t AS mt, m.w.v AS mv, a.w.t AS atime, a.w.v AS av, b.w.t AS btime, b.w.v AS bv
        | FROM base m LEFT JOIN a ON m.id=a.id LEFT JOIN b ON m.id=b.id""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW combined_max_by REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect("combined_max_by", query)
    RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("combined_max_by")).map(_.stepName) should contain(
      "create_shared_max_by"
    )
    sql("INSERT INTO max_by_initial VALUES ('B',8,20,2),('c',4,7,1),(NULL,5,8,2)")
    refreshMv("combined_max_by")
    assertMvCorrect("combined_max_by", query)
  }

  it("reuses the checked winner rows and releases both decisive and ambiguous comparisons") {
    sql("CREATE TABLE max_by_rows (id INT, t INT, v INT) USING DELTA")
    sql("INSERT INTO max_by_rows VALUES (1,9,20),(1,5,3),(2,6,8),(3,4,50),(NULL,4,32)")
    val query =
      """WITH mandatory AS (
        | SELECT id, max_by(named_struct('t',t,'v',v),t) AS w FROM max_by_rows GROUP BY id
        |), optional AS (
        | SELECT id, max_by(named_struct('t',t,'v',v),t) AS w FROM max_by_rows WHERE v < 10 GROUP BY id
        |)
        |SELECT m.id, m.w.t AS mt, m.w.v AS mv, o.w.t AS ot, o.w.v AS ov
        |FROM mandatory m LEFT JOIN optional o ON m.id=o.id""".stripMargin
    // Covers a tied STRICT view created before the determinism check.
    Incrementalization.asOlderEngine {
      sql(s"CREATE MATERIALIZED VIEW bounded_winners REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
    def count(name: String): Int =
      RefreshProfileCatalog.scanAll(spark).count(r => r.viewName.endsWith("bounded_winners") && r.stepName == name)
    val log = org.openivm.spark.common.DeltaTableVersion.deltaLogOption(spark, mvDataLocation("bounded_winners")).get
    val measured = log.update().checksumOpt.isDefined
    if (spark.version.startsWith("4.")) assert(measured)
    def caches = spark.sparkContext.getPersistentRDDs.iterator.collect {
      case (id, rdd) if rdd.name == "openivm_checked_winners" => id
    }.toSet
    val folds          = if (measured) 1 else 0
    val existingCaches = caches
    // An older base row can still supply an improved optional winner.
    sql("INSERT INTO max_by_rows VALUES (1,7,5),(3,9,12),(NULL,5,21)")
    refreshMv("bounded_winners")
    assertMvCorrect("bounded_winners", query)
    count("max_by_checked_winners") shouldBe folds
    (caches -- existingCaches) shouldBe empty
    // A duplicated incoming rank must still take the tie repair.
    sql("INSERT INTO max_by_rows VALUES (1,10,7),(1,10,7),(4,1,1)")
    refreshMv("bounded_winners")
    assertMvCorrect("bounded_winners", query)
    count("max_by_checked_winners") shouldBe folds
    (caches -- existingCaches) shouldBe empty
    count("max_by_winner_merge") shouldBe (2 - folds)

    // Make the next input and the stored result fit separately, but not together.
    // The distributed comparison must retain the untouched group (including
    // earlier optional winners) while replacing the changed ones.
    if (measured) {
      val source = org.openivm.spark.common.DeltaTableVersion.deltaLogOption(spark, "max_by_rows").get
      val before = source.update().sizeInBytes
      sql("INSERT INTO max_by_rows VALUES (1,12,23),(2,9,13),(3,12,17),(NULL,10,5)")
      val bytes    = math.max(log.update().sizeInBytes, source.update().sizeInBytes - before)
      val limit    = "spark.sql.adaptive.advisoryPartitionSizeInBytes"
      val previous = spark.conf.getOption(limit)
      spark.conf.set(limit, s"${bytes}b")
      try refreshMv("bounded_winners")
      finally previous.fold(spark.conf.unset(limit))(spark.conf.set(limit, _))
      assertMvCorrect("bounded_winners", query)
      RefreshProfileCatalog
        .scanAll(spark)
        .filter(r => r.viewName.endsWith("bounded_winners") && r.stepName == "max_by_checked_winners")
        .map(_.detail) should contain("writers=2")
      (caches -- existingCaches) shouldBe empty
    }
  }

  it("skips losing appends and distinguishes new groups from updates to filtered winners") {
    sql("CREATE TABLE offers(id INT, t INT, v INT) USING DELTA")
    sql("INSERT INTO offers VALUES (1,9,20),(1,5,3),(2,6,8),(NULL,4,32)")
    val query =
      """WITH mandatory AS (
        | SELECT id, max_by(named_struct('t',t,'v',v),struct(t,v)) AS w FROM offers GROUP BY id
        |), optional AS (
        | SELECT id, max_by(named_struct('t',t,'v',v),struct(t,v)) AS w FROM offers WHERE v < 10 GROUP BY id
        |)
        |SELECT m.id, m.w.t AS mt, m.w.v AS mv, o.w.t AS ot, o.w.v AS ov
        |FROM mandatory m LEFT JOIN optional o ON m.id=o.id""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW offer_winners REFRESH POLICY INCREMENTAL STRICT AS $query")
    val log = org.openivm.spark.common.DeltaTableVersion.deltaLogOption(spark, mvDataLocation("offer_winners")).get
    def check(values: String, step: String): Unit = {
      sql("INSERT INTO offers VALUES " + values)
      refreshMv("offer_winners")
      assertMvCorrect("offer_winners", query)
      RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("offer_winners")).map(_.stepName) should contain(
        step
      )
    }
    val initial = log.update().version
    check("(1,2,7),(NULL,3,10)", "max_by_unchanged")
    log.update().version shouldBe initial
    check("(1,3,13),(4,6,3)", "max_by_append")
    log.update().version shouldBe (initial + 1)
    // Force the distributed join. A new optional winner must not drop any
    // untouched group, even when the primary winner does not change.
    val limit    = "spark.sql.adaptive.advisoryPartitionSizeInBytes"
    val previous = spark.conf.getOption(limit)
    spark.conf.set(limit, "1b")
    try check("(1,7,5),(NULL,8,7)", "max_by_winner_merge")
    finally previous.fold(spark.conf.unset(limit))(spark.conf.set(limit, _))
  }

  it("recovers earlier optional winners when a group first enters the result") {
    sql("CREATE TABLE max_by_feed (id INT, t INT, kind INT, v INT) USING DELTA")
    sql("INSERT INTO max_by_feed VALUES (1,9,2,70),(3,4,1,50)")
    val query =
      """WITH mandatory AS (
        | SELECT id, max_by(named_struct('t',t,'v',v),struct(t,v)) AS w FROM max_by_feed WHERE kind=1 GROUP BY id
        |), optional AS (
        | SELECT id, max_by(named_struct('t',t,'v',v),struct(t,v)) AS w FROM max_by_feed WHERE kind=2 GROUP BY id
        |)
        |SELECT m.id, m.w.t AS mt, m.w.v AS mv, o.w.t AS ot, o.w.v AS ov
        |FROM mandatory m LEFT JOIN optional o ON m.id=o.id""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW max_by_current REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect("max_by_current", query)
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.viewName.endsWith("max_by_current"))
      .map(_.stepName) should not contain "create_shared_max_by"
    sql("INSERT INTO max_by_feed VALUES (1,8,1,80),(2,NULL,1,20),(3,6,2,60)")
    refreshMv("max_by_current")
    assertMvCorrect("max_by_current", query)
    val steps = RefreshProfileCatalog.scanAll(spark).map(_.stepName).toSet
    steps should contain("coalesced_cdf_group")
    steps should contain("max_by_stored_winners")
    steps should contain("max_by_winner_merge")
    sql("DELETE FROM max_by_feed WHERE id=1 AND kind=1")
    refreshMv("max_by_current")
    assertMvCorrect("max_by_current", query)
  }
}
