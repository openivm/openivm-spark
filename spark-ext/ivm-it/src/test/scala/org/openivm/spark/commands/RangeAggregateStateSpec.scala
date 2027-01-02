package org.openivm.spark.commands

import org.openivm.spark.common.{CdfChangeBatch, CreatePublicationLedger, MvCatalog, MvMetadata, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class RangeAggregateStateSpec extends IvmParitySpecBase("signed-interval-groups") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map("spark.openivm.profile.refresh" -> "true")
  private val query = """
    |WITH marks AS (
    |  SELECT k, a AS pos, 1 AS sign FROM segments
    |  UNION ALL SELECT k, b + 1 AS pos, -1 AS sign FROM segments
    |), totals AS (
    |  SELECT k, pos, SUM(sign) AS change FROM marks GROUP BY k, pos
    |), population AS (
    |  SELECT k, COUNT(*) AS n FROM entries GROUP BY k
    |)
    |SELECT t.k, t.pos, p.n, SUM(change) OVER (
    |  PARTITION BY t.k ORDER BY t.pos, p.n ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    |) AS active
    |FROM totals t LEFT JOIN population p ON t.k <=> p.k
    |""".stripMargin

  it("maintains zero-sum groups, retractions, NULLs and empty inputs and rejects stale generations") {
    sql("CREATE TABLE segments (k STRING, a INT, b INT) USING DELTA")
    sql("CREATE TABLE entries (k STRING) USING DELTA")
    sql("INSERT INTO segments VALUES ('a',2,1),('a',1,3),('a',1,3),(NULL,NULL,3)")
    sql("INSERT INTO entries VALUES ('a'),('a'),('x'),(NULL)")
    val names    = Seq("default.segments", "default.entries")
    val schemas  = names.map(n => n -> spark.table(n).schema).toMap
    val location = "range-spec-" + java.util.UUID.randomUUID()
    def prepare(previous: Option[String], versions: Map[String, Long]) = {
      val plan      = spark.sql(query).queryExecution.analyzed
      val snapshots = CdfCreateSnapshots.capture(spark, names, schemas, Nil, plan)
      val delta = versions.toSeq.collect {
        case (name, v) if v < snapshots.versions(name) => CdfChangeBatch(name, v, snapshots.versions(name))
      }
      RangeAggregateState.attempt(spark, location, plan, snapshots, previous, delta) -> snapshots.versions
    }
    def check(p: RangeAggregateState.Prepared): Unit = {
      val expected = spark.sql(query)
      assert(p.rows.exceptAll(expected).union(expected.exceptAll(p.rows)).take(1).isEmpty)
    }
    val (first, original) = prepare(None, Map.empty)
    check(first.get)
    val borrowed = prepare(Some(first.get.stamp), original)._1.get
    assert(borrowed.stamp == first.get.stamp)
    borrowed.discard()
    val reused = prepare(Some(first.get.stamp), original)._1.get
    check(reused)
    reused.committed()
    sql("UPDATE segments SET a=0, b=2 WHERE a=1")
    sql("DELETE FROM entries WHERE k='a'")
    sql("INSERT INTO entries VALUES ('x'), ('z')")
    assert(prepare(Some(first.get.stamp), Map.empty)._1.isEmpty)
    val (second, ver2) = prepare(Some(first.get.stamp), original)
    check(second.get)
    RangeAggregateState.reclaim(spark, second.get.committed())
    assert(prepare(Some(first.get.stamp), original)._1.isEmpty)
    sql("DELETE FROM segments")
    val (empty, ver3) = prepare(Some(second.get.stamp), ver2)
    check(empty.get)
    empty.get.committed()
    sql("INSERT INTO segments VALUES (NULL,1,NULL),('other',9,8)")
    val (last, _) = prepare(Some(empty.get.stamp), ver3)
    check(last.get)
    last.get.committed()
    last.get.discard()
  }

  it("recovers committed range groups at the CREATE watermarks before processing later changes") {
    sql("CREATE TABLE retry_segments (k STRING, a INT, b INT) USING DELTA")
    sql("CREATE TABLE retry_entries (k STRING) USING DELTA")
    sql("INSERT INTO retry_segments VALUES ('a',1,3)")
    sql("INSERT INTO retry_entries VALUES ('a')")
    val ranges = query.replace("segments", "retry_segments").replace("entries", "retry_entries")
    val input =
      s"SELECT pos, SUM(n) AS listed, SUM(active) AS live, CURRENT_TIMESTAMP() AS as_of FROM ($ranges) r GROUP BY pos"
    val mv     = "retry_ranges"
    val id     = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    val create = s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $input"
    def meta   = MvCatalog.lookup(spark, id).get
    sql(create)
    val initial = meta
    // Reproduce a committed backing table without the metadata publication. The publication records the table
    // with its catalog row, so a lost one leaves neither.
    MvCatalog.remove(spark, id)
    CreatePublicationLedger.forgetUnpublished(
      spark,
      id,
      initial.location,
      initial.properties(MvMetadata.TargetDeltaTableIdKey)
    )
    sql("INSERT INTO retry_segments VALUES ('a',5,7)")
    sql(create)
    assert(meta.properties(RangeAggregateState.Property) == initial.properties(RangeAggregateState.Property))
    assert(meta.changeWatermarks == initial.changeWatermarks)
    assert(meta.lastVersion == initial.lastVersion)
    refreshMv(mv)
    val micros = org.apache.spark.sql.catalyst.util.DateTimeUtils.instantToMicros(ClockedCdf.recordedInstant(meta).get)
    assertMvCorrect(mv, input.replace("CURRENT_TIMESTAMP()", s"timestamp_micros($micros)"))
  }

  it("publishes only changed range outputs across clock ticks and duplicate retractions") {
    sql("CREATE TABLE diff_segments (k STRING, a INT, b INT) USING DELTA")
    sql("CREATE TABLE diff_entries (k STRING) USING DELTA")
    sql("INSERT INTO diff_segments VALUES ('a',1,3),('b',1,3),('c',2,5)")
    sql("INSERT INTO diff_entries VALUES ('a'),('b'),('c')")
    val ranges       = query.replace("segments", "diff_segments").replace("entries", "diff_entries")
    val input        = s"SELECT pos, active FROM ($ranges) r WHERE pos <= DAYOFMONTH(CURRENT_TIMESTAMP())"
    val view         = "diff_ranges"
    def at(day: Int) = java.time.Instant.parse(f"2026-03-$day%02dT10:00:00Z")
    def check(day: Int): Unit =
      assertMvCorrect(view, input.replace("CURRENT_TIMESTAMP()", s"TIMESTAMP '${at(day).toString}'"))
    EvaluationClock.withFixedClock(at(3)) {
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $input")
    }
    check(3)
    val before = mvDataVersion(view)
    EvaluationClock.withFixedClock(at(4)) { refreshMv(view) }
    check(4)
    val after = mvDataVersion(view)
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", before + 1L)
      .option("endingVersion", after)
      .load(mvDataLocation(view))
    changes.where("_change_type = 'insert'").count() shouldBe 2L
    changes.where("_change_type = 'delete'").count() shouldBe 0L
    EvaluationClock.withFixedClock(at(4)) { refreshMv(view) }
    check(4)
    mvDataVersion(view) shouldBe after
    sql("DELETE FROM diff_segments WHERE k='a'")
    EvaluationClock.withFixedClock(at(4)) { refreshMv(view) }
    check(4)
    sql("DELETE FROM diff_segments")
    EvaluationClock.withFixedClock(at(6)) { refreshMv(view) }
    check(6)
  }

  it("advances strict range groups and refuses to refresh without a verified generation") {
    sql("CREATE TABLE strict_segments (k STRING, a INT, b INT) USING DELTA")
    sql("CREATE TABLE strict_entries (k STRING) USING DELTA")
    sql("INSERT INTO strict_segments VALUES ('a',1,3),('a',2,1),('b',2,4)")
    sql("INSERT INTO strict_entries VALUES ('a'),('a'),('b')")
    // The final aggregate does not expose the window partition key.
    val ranges = query.replace("segments", "strict_segments").replace("entries", "strict_entries")
    val input =
      s"SELECT pos, SUM(n) AS listed, SUM(active) AS live, CURRENT_TIMESTAMP() AS as_of FROM ($ranges) r GROUP BY pos"
    val view = "strict_ranges"
    val id   = spark.sessionState.sqlParser.parseTableIdentifier(view)
    def meta = MvCatalog.lookup(spark, id).get
    def check(): Unit = {
      val instant = ClockedCdf.recordedInstant(meta).get
      val micros  = org.apache.spark.sql.catalyst.util.DateTimeUtils.instantToMicros(instant)
      assertMvCorrect(view, input.replace("CURRENT_TIMESTAMP()", s"timestamp_micros($micros)"))
    }
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $input")
    val created = meta
    check()
    sql("ALTER TABLE strict_segments SET TBLPROPERTIES ('owner.note'='checked')")
    refreshMv(view)
    check()
    val maintained = meta
    assert(maintained.changeWatermarks != created.changeWatermarks)
    assert(ClockedCdf.recordedInstant(maintained).get.isAfter(ClockedCdf.recordedInstant(created).get))
    sql("ALTER TABLE strict_segments UNSET TBLPROPERTIES ('owner.note')")
    sql("UPDATE strict_segments SET a=0 WHERE k='a'")
    sql("DELETE FROM strict_entries WHERE k='b'")
    refreshMv(view)
    check()
    val updated = meta
    assert(updated.properties(RangeAggregateState.Property) != maintained.properties(RangeAggregateState.Property))
    val steps  = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.split('.').last == view)
    val netted = steps.find(r => r.stepName == "change_images_netted" && r.detail == "inputs=2")
    assert(netted.nonEmpty)
    val probes = Set("clocked_probe_reused", "clocked_probe_staged")
    assert(!steps.exists(r => r.refreshId == netted.get.refreshId && probes(r.stepName)))
    refreshMv(view)
    check()
    assert(ClockedCdf.recordedInstant(meta).get.isAfter(ClockedCdf.recordedInstant(updated).get))
    assert(meta.properties(RangeAggregateState.Property) == updated.properties(RangeAggregateState.Property))
    val current = meta
    sql("INSERT INTO strict_segments VALUES ('a',7,8)")
    for (state <- Seq(None, Some(created.properties(RangeAggregateState.Property)))) {
      val props = (current.properties - RangeAggregateState.Property) ++ state.map(RangeAggregateState.Property -> _)
      MvCatalog.upsert(spark, current.copy(properties = props))
      val ex = intercept[IllegalStateException](refreshMv(view))
      assert(ex.getMessage.contains("clocked_cdf_plan_unavailable"))
      assert(meta.lastVersion == current.lastVersion && meta.changeWatermarks == current.changeWatermarks)
    }
    MvCatalog.upsert(spark, current)
    refreshMv(view)
    check()
  }

  it("#800 applies a receipt-only publication and later changed rows to saved STRICT range groups") {
    sql("CREATE TABLE ras800_feed USING DELTA AS SELECT 'a' AS k,1 AS a,3 AS b")
    sql("CREATE TABLE ras800_entries USING DELTA AS SELECT 'a' AS k")
    sql(
      "CREATE MATERIALIZED VIEW ras800_publisher TBLPROPERTIES (" +
        "'openivm.publish.table'='ras800_segments','openivm.publish.replace'='true'," +
        "'delta.enableChangeDataFeed'='true') " +
        "REFRESH POLICY INCREMENTAL STRICT AS SELECT k,a,b FROM ras800_feed"
    )
    sql("ALTER TABLE ras800_segments SET TBLPROPERTIES ('delta.checkpointInterval'='1')")
    val ranges = query.replace("segments", "ras800_segments").replace("entries", "ras800_entries")
    val body =
      s"SELECT pos,SUM(n) AS listed,SUM(active) AS live,CURRENT_TIMESTAMP() AS as_of FROM ($ranges) r GROUP BY pos"
    val view = "ras800_ranges"
    val at   = java.time.Instant.parse("2026-03-10T10:30:00Z")
    EvaluationClock.withFixedClock(at.minusSeconds(1)) {
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body")
    }
    val log    = org.openivm.spark.common.DeltaTableVersion.deltaLogOption(spark, "ras800_segments").get
    val before = log.update()
    log.checkpoint(before)
    refreshMv("ras800_publisher")
    val renewed = log.update()
    renewed.version shouldBe before.version + 1
    renewed.metadata.configuration("openivm.publication.commit") shouldBe renewed.version.toString
    renewed.allFiles.collect().toSet shouldBe before.allFiles.collect().toSet
    sql("UPDATE ras800_feed SET b=5 WHERE k='a'")
    refreshMv("ras800_publisher")
    EvaluationClock.withFixedClock(at) { refreshMv(view) }
    assertMvCorrect(view, body.replace("CURRENT_TIMESTAMP()", s"TIMESTAMP '$at'"))
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.split('.').last == view).map(_.stepName)
    steps should contain("range_input_groups_apply")
    steps should not contain "range_input_groups_rebaseline"
  }

  it("updates the range inputs from CDF without freezing a statement clock or losing downstream changes") {
    sql("CREATE TABLE segments_live (k STRING, a INT, b INT) USING DELTA")
    sql("CREATE TABLE entries_live (k STRING) USING DELTA")
    sql("INSERT INTO segments_live VALUES ('a',2,1),('a',1,3),('a',1,3),('b',2,4)")
    sql("INSERT INTO entries_live VALUES ('a'),('a'),('b')")
    val input   = query.replace("segments", "segments_live").replace("entries", "entries_live")
    val clocked = input.replace("AS active", "AS active, CURRENT_TIMESTAMP() AS as_of")
    val child   = "SELECT k, pos, n, active FROM running_ranges"
    sql(s"CREATE MATERIALIZED VIEW running_ranges REFRESH POLICY AUTO AS $clocked")
    sql(s"CREATE MATERIALIZED VIEW live_ranges REFRESH POLICY INCREMENTAL STRICT AS $child")
    val before = spark.table("running_ranges").select("as_of").head().getTimestamp(0)
    sql("UPDATE segments_live SET a=0 WHERE k='a' AND a=1")
    sql("DELETE FROM entries_live WHERE k='b'")
    refreshMv("running_ranges")
    refreshMv("live_ranges")
    val clocks = spark.table("running_ranges").select("as_of").distinct().collect()
    assert(clocks.length == 1 && clocks.head.getTimestamp(0).after(before))
    assertMvCorrect("live_ranges", input)
    def steps(name: String): Int =
      RefreshProfileCatalog
        .scanAll(spark)
        .count(r => r.viewName.split('.').last == "running_ranges" && r.stepName == name)
    val applied = steps("range_input_groups_apply")
    assert(applied == 1)

    // The projected statement timestamp still advances when none of the
    // input tables commits. That must not rebaseline the range state.
    refreshMv("running_ranges")
    refreshMv("live_ranges")
    val next = spark.table("running_ranges").select("as_of").distinct().collect()
    assert(next.length == 1 && next.head.getTimestamp(0).after(clocks.head.getTimestamp(0)))
    assertMvCorrect("live_ranges", input)
    assert(steps("range_input_groups_rebaseline") == 0)
    assert(steps("range_input_groups_apply") == applied + 1)

    sql("INSERT OVERWRITE TABLE segments_live VALUES ('a',4,7), ('b',3,5)")
    refreshMv("running_ranges")
    refreshMv("live_ranges")
    assertMvCorrect("live_ranges", input)
    assert(steps("range_input_groups_rebaseline") == 1)
    assert(steps("range_input_groups_apply") == applied + 1)

    sql("INSERT INTO segments_live VALUES ('b',6,8)")
    refreshMv("running_ranges")
    refreshMv("live_ranges")
    assertMvCorrect("live_ranges", input)
    assert(steps("range_input_groups_apply") == applied + 2)
  }
}
