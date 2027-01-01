package org.openivm.spark.commands

import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  RefreshProfileCatalog
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class DirectCdfDistinctSpec extends IvmParitySpecBase("direct-cdf-distinct") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey               -> "true",
    DistinctPresence.SignedProjectionEnabledKey -> "true"
  )

  private def combinedKeys(source: String): String =
    s"""WITH all_keys AS (
       |  SELECT k, x FROM $source
       |  UNION ALL SELECT 'fixed' AS k, x FROM $source
       |), combined AS (
       |  SELECT DISTINCT k, x, COALESCE(k, 'unknown') AS value_label FROM all_keys
       |) SELECT * FROM combined""".stripMargin

  it("counts exact DISTINCT text tuples from the collected CDF interval") {
    val src   = "dcd_text_src"
    val mv    = "dcd_text_mv"
    val query = s"SELECT DISTINCT k AS label,g FROM $src WHERE id>0"
    sql(s"CREATE TABLE $src (k STRING,g INT,id INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (CAST(X'80' AS STRING),1,1),(CAST(X'EFBFBD' AS STRING),1,2),(NULL,1,3)")
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(s"DELETE FROM $src WHERE id=1")
    CommandConcurrencyInjection.withAfterRefreshCollect {
      sql(s"INSERT INTO $src VALUES (CAST(X'80' AS STRING),1,4)").collect()
    }(refreshMv(mv))
    assertMvCorrect(mv, s"$query AND id<4")
    refreshMv(mv)
    assertMvCorrect(mv, query)
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(mv)).map(_.stepName)
    steps should contain("counted_distinct_projection")
  }

  it("counts signed projection rows and appends only new UNION members") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE events (id INT, k STRING, x INT) USING DELTA")
    sql("INSERT INTO events VALUES (1, 'a', 1), (2, 'a', 1), (3, NULL, 3)")
    val counted = "SELECT DISTINCT k, x FROM events WHERE x > 0"
    sql(s"CREATE MATERIALIZED VIEW counted_events $policy AS $counted")
    val union = combinedKeys("counted_events")
    sql(s"CREATE MATERIALIZED VIEW combined_keys $policy AS $union")
    sql(s"CREATE MATERIALIZED VIEW key_count $policy AS SELECT COUNT(*) AS n FROM combined_keys")
    def check(): Unit = {
      refreshMv("counted_events")
      refreshMv("combined_keys")
      refreshMv("key_count")
      assertMvCorrect("counted_events", counted)
      assertMvCorrect("combined_keys", union)
      assertMvCorrect("key_count", s"SELECT COUNT(*) AS n FROM ($union)")
    }
    sql("INSERT INTO events VALUES (4, 'b', 1), (5, NULL, 3), (6, 'z', 0)")
    check()
    val steps = RefreshProfileCatalog.scanAll(spark).map(_.stepName).toSet
    steps should contain("cdf_distinct_count_merge")
    steps should contain("cdf_distinct_union_append")
    sql("DELETE FROM events WHERE id IN (2,3)")
    check()
    sql("UPDATE events SET k='moved', x=4 WHERE id=4")
    check()
    sql("DELETE FROM events WHERE id IN (1,5)")
    check()
  }

  it("keeps duplicate counts and colliding DISTINCT tuples across bounded CDF repairs") {
    val policy  = "REFRESH POLICY INCREMENTAL STRICT"
    val parts   = "spark.sql.shuffle.partitions"
    val cost    = "spark.sql.files.openCostInBytes"
    val initial = Seq(parts, cost).map(k => k -> spark.conf.get(k))
    try {
      spark.conf.set(parts, "4")
      sql("CREATE TABLE deliveries(id INT, l INT, r INT) USING DELTA")
      // xxhash64 skips NULLs. (1,NULL) and (NULL,1) share a bucket but have different counts.
      sql("INSERT INTO deliveries VALUES (1,1,NULL), (2,1,NULL), (3,NULL,1), (4,3,4)")
      val query = "SELECT DISTINCT l,r FROM deliveries"
      sql(s"CREATE MATERIALIZED VIEW pairs $policy AS $query")
      sql(s"CREATE MATERIALIZED VIEW pair_count $policy AS SELECT COUNT(*) AS n FROM pairs")
      val path     = mvDataLocation("pairs")
      val log      = org.openivm.spark.common.DeltaTableVersion.deltaLogOption(spark, path).get
      val measured = log.update().checksumOpt.isDefined
      if (spark.version.startsWith("4.")) measured shouldBe true
      def check(dml: String, compact: Boolean = measured, replaced: Boolean = false): Unit = {
        sql(dml)
        refreshMv("pairs")
        refreshMv("pair_count")
        assertMvCorrect("pairs", query)
        assertMvCorrect("pair_count", s"SELECT COUNT(*) AS n FROM ($query)")
        val expected = sql("SELECT l,r,COUNT(*) AS n FROM deliveries GROUP BY l,r")
        val stored   = spark.read.format("delta").load(path).selectExpr("l", "r", DistinctPresence.CountColumn)
        assert(expected.exceptAll(stored).isEmpty && stored.exceptAll(expected).isEmpty)
        val steps = RefreshProfileCatalog
          .scanAll(spark)
          .filter(_.viewName.endsWith("pairs"))
          .groupBy(_.refreshId)
          .values
          .maxBy(_.head.profileTimestamp.getTime)
          .map(_.stepName)
        steps should contain(if (compact) "cdf_distinct_count_repair" else "cdf_distinct_count_merge")
        if (replaced && spark.version.startsWith("4.")) steps should contain("slice_file_write")
      }
      check("INSERT INTO deliveries VALUES (5,8,7), (6,8,7)")
      check("DELETE FROM deliveries WHERE id=2", replaced = true)
      if (measured) {
        val version = log.update().version
        val changes = spark.read
          .format("delta")
          .option("readChangeFeed", "true")
          .option("startingVersion", version)
          .option("endingVersion", version)
          .load(path)
          .select("l", "r", DistinctPresence.CountColumn, "_change_type")
          .collect()
        import org.apache.spark.sql.Row
        changes.toSeq should contain theSameElementsAs Seq(
          Row(1, null, 2L, "delete"),
          Row(1, null, 1L, "insert"),
          Row(null, 1, 1L, "delete"),
          Row(null, 1, 1L, "insert")
        )
      }
      check("UPDATE deliveries SET l=7, r=8 WHERE id=1")
      check("DELETE FROM deliveries WHERE id=3")
      spark.conf.set(cost, "1")
      check("INSERT INTO deliveries VALUES (7,3,4)", compact = false)
    } finally initial.foreach { case (k, v) => spark.conf.set(k, v) }
  }

  it("counts every exploded CDF element including repeated and nullable values") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE documents (id INT, k STRING, items STRING) USING DELTA")
    sql("""INSERT INTO documents VALUES
          |(1, 'a', '["x","x",null]'), (2, 'a', '["x"]'), (3,'a','[]'), (4,'b',NULL)""".stripMargin)
    sql(s"CREATE MATERIALIZED VIEW published $policy AS SELECT k,items FROM documents")
    val distinct = """WITH entries AS (
                     | SELECT p.k,item FROM published AS p
                     | LATERAL VIEW EXPLODE(from_json(p.items,'array<string>')) AS item
                     | WHERE p.items IS NOT NULL
                     |) SELECT DISTINCT k,item FROM entries""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW topics $policy AS $distinct")
    val consumer = "SELECT k, count(*) n FROM topics GROUP BY k"
    sql(s"CREATE MATERIALIZED VIEW topic_count $policy AS $consumer")
    def check(): Unit = {
      refreshMv("published")
      refreshMv("topics")
      refreshMv("topic_count")
      assertMvCorrect("topics", distinct)
      assertMvCorrect("topic_count", consumer)
      val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("topics"))
      steps.groupBy(_.refreshId).values.maxBy(_.head.profileTimestamp.getTime).map(_.stepName) should contain(
        "cdf_distinct_count_merge"
      )
    }
    sql("""UPDATE documents SET items='["y",null,"y"]' WHERE id=1""")
    check()
    sql("DELETE FROM documents WHERE id=2")
    check()
    sql("UPDATE documents SET items=NULL WHERE id=1")
    check()
  }

  for (full <- Seq(false, true); changed <- Seq(false, true)) {
    val strict  = "INCREMENTAL STRICT"
    val initial = if (full) "FULL" else strict
    val middle  = if (full) strict else "FULL"
    it(s"consumes a counted DISTINCT policy round trip from $initial (changed: $changed)") {
      restartSpark(extraSparkConf + (FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true"))
      val suffix   = s"${full}_$changed"
      val events   = s"dcd_events_$suffix"
      val counted  = s"counted_events_$suffix"
      val combined = s"combined_keys_$suffix"
      sql(s"CREATE TABLE $events (id INT, k STRING, x INT) USING DELTA")
      sql(s"INSERT INTO $events VALUES (1,'a',1),(2,'a',1),(3,NULL,3)")
      val input = s"SELECT DISTINCT k, x FROM $events WHERE x > 0"
      sql(s"CREATE MATERIALIZED VIEW $counted REFRESH POLICY $initial AS $input")
      val union = combinedKeys(counted)
      sql(s"CREATE MATERIALIZED VIEW $combined REFRESH POLICY $strict AS $union")
      val before = mvDataVersion(combined)
      def hiddenCount =
        spark.read.format("delta").load(mvDataLocation(counted)).columns.contains(DistinctPresence.CountColumn)
      if (changed) sql(s"INSERT INTO $events VALUES (4,'b',1),(5,NULL,3)")
      sql(s"ALTER MATERIALIZED VIEW $counted SET REFRESH POLICY $middle")
      hiddenCount shouldBe full
      sql(s"ALTER MATERIALIZED VIEW $counted SET REFRESH POLICY $initial")
      hiddenCount shouldBe !full
      assertMvCorrect(counted, input)
      refreshMv(combined)
      assertMvCorrect(combined, union)
      val id     = spark.sessionState.sqlParser.parseTableIdentifier(combined)
      val meta   = MvCatalog.lookup(spark, id).get
      val source = meta.sourceTables.head
      val end    = mvDataVersion(counted)
      meta.changeWatermarks(source) shouldBe ChangeWatermark.DeltaVersion(end)
      CdfWatermarkCatalog.get(spark, combined, source) shouldBe Some(end)
      mvDataVersion(combined) shouldBe before + (if (changed) 1L else 0L)
    }
  }

  it("rejects unrelated schema edits and restored public fields inside a projected layout interval") {
    sql("CREATE TABLE dcd_history (k STRING, x INT) USING DELTA")
    val log = DeltaTableVersion.deltaLogOption(spark, "dcd_history").get
    def overwrite(columns: String): Unit =
      sql(s"SELECT 'a' AS k, $columns").write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(log.dataPath.toString)

    def reject(change: => Unit): Unit = {
      val start = log.update()
      change
      val invalid = log.update().version
      overwrite("1 AS x")
      val end = log.update()
      end.metadata.schema shouldBe start.metadata.schema
      val layout = CdfCreateSnapshots.ProjectedLayout(end.version, Seq("k", "x"))
      val error = intercept[IllegalArgumentException] {
        CdfCreateSnapshots.verifyChanges(
          log,
          start.metadata.id,
          start.version,
          end.version,
          allowMaintenance = true,
          layout = Some(layout)
        )
      }
      error.getMessage should include(s"Unverified Delta metadata or protocol change at version $invalid")
    }
    reject(sql("ALTER TABLE dcd_history ADD COLUMNS (openivm_distinct_count BIGINT)").collect())
    reject(overwrite("1 AS x, 0 AS unrelated"))
    reject(overwrite("CAST(1 AS BIGINT) AS x"))
  }
}
