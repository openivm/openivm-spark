package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.expressions.ExpressionSet
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class NetProjectionSnapshotCdfSpec extends IvmParitySpecBase("projection-snapshot-cdf") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey   -> "true",
    AppendOnlyProjection.EnabledKey -> "true"
  )

  it("reprojects a pinned parent without dropping colliding rows or duplicate deliveries") {
    sql("CREATE TABLE source_bag(id INT, a STRING, b STRING) USING DELTA")
    sql("INSERT INTO source_bag VALUES (1,NULL,'X'), (2,'x',NULL), (3,'x',NULL), (4,NULL,NULL)")
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE MATERIALIZED VIEW parent_bag $policy AS SELECT * FROM source_bag")
    val q = "SELECT lower(a) a, lower(b) b FROM parent_bag WHERE id > 0"
    sql(s"CREATE MATERIALIZED VIEW projected_bag $policy AS $q")
    val counts = "SELECT a, count(*) n FROM projected_bag GROUP BY a"
    sql(s"CREATE MATERIALIZED VIEW bag_counts $policy AS $counts")
    def check(): Unit = {
      refreshMv("parent_bag")
      refreshMv("projected_bag")
      refreshMv("bag_counts")
      assertMvCorrect("projected_bag", q)
      assertMvCorrect("bag_counts", counts)
    }
    // Both (NULL, 'x') and ('x', NULL) hash to the same bucket.
    sql("UPDATE source_bag SET b='y' WHERE id=1")
    check()
    sql("DELETE FROM source_bag WHERE id=2")
    check()
    sql("INSERT INTO source_bag VALUES (5,'z',NULL)")
    check()
    // Preserve the signed repair when the log does not have a checksum.
    val plan        = spark.table("parent_bag").queryExecution.analyzed
    val log         = org.openivm.spark.common.DeltaTableVersion.deltaLogFromPlan(plan).get
    val hasChecksum = log.update().checksumOpt.isDefined
    if (spark.version.startsWith("4.")) assert(hasChecksum)
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("projected_bag"))
    steps.count(_.stepName == "signed_projection_replace") shouldBe 2
    steps.count(_.stepName == "signed_projection_snapshot") shouldBe (if (hasChecksum) 2 else 0)
  }
}

class NetProjectionCdfSpec extends IvmParitySpecBase("net-projection-cdf") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey     -> "true",
    FeatureGate.LookupCacheEnabledKey -> "true",
    FeatureGate.RepairLimitMinMsKey   -> Long.MaxValue.toString,
    AppendOnlyProjection.EnabledKey   -> "true"
  )

  it("expires only a complete timestamp prefix after filtering and projecting duplicate events") {
    sql("CREATE TABLE np_events(id BIGINT, resource STRING, event_time TIMESTAMP, staged BOOLEAN) USING DELTA")
    sql("""INSERT INTO np_events SELECT id, CAST(id DIV 2 AS STRING),
          | timestamp_micros(id DIV 2), id % 10 <> 0 FROM range(700000)""".stripMargin)
    sql("INSERT INTO np_events VALUES (-1, 'timeless', NULL, true)")
    val query = "SELECT resource, event_time FROM np_events WHERE staged"
    sql(s"CREATE MATERIALIZED VIEW np_staged REFRESH POLICY INCREMENTAL STRICT AS $query")
    def check(): Long = {
      refreshMv("np_staged")
      assertMvCorrect("np_staged", query)
      RefreshProfileCatalog
        .scanAll(spark)
        .count(r => r.viewName.endsWith("np_staged") && r.stepName == "projection_cdf_range_expiry")
        .toLong
    }
    val version = mvDataVersion("np_staged") + 1
    sql("DELETE FROM np_events WHERE id BETWEEN 0 AND 223999")
    sql("INSERT INTO np_events VALUES (224000, 'late', timestamp_micros(112000), true)")
    check() shouldBe 1L
    mvDataVersion("np_staged") shouldBe version
    val feed = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version)
      .option("endingVersion", version)
      .load(mvDataLocation("np_staged"))
      .select("resource", "event_time", "_change_type")
    val expected = sql("""SELECT CAST(id DIV 2 AS STRING), timestamp_micros(id DIV 2), 'delete'
                         |FROM range(224000) WHERE id % 10 <> 0
                         |UNION ALL SELECT 'late', timestamp_micros(112000), 'insert'""".stripMargin)
    feed.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(feed).count() shouldBe 0L
    sql("DELETE FROM np_events WHERE id BETWEEN 224000 AND 449999 AND id <> 224003")
    check() shouldBe 1L
    sql("DELETE FROM np_events WHERE id < 680000")
    check() shouldBe 1L
  }
  it("counts all timestamp candidates before comparing the second prefix and rejects scattered deletes") {
    sql("CREATE TABLE np_times(id BIGINT, intake TIMESTAMP, event_time TIMESTAMP) USING DELTA")
    sql("""INSERT INTO np_times SELECT id, timestamp_micros(500000 - id), timestamp_micros(id)
          |FROM range(500000)""".stripMargin)
    val query = "SELECT intake, event_time FROM np_times"
    val view  = "np_times_view"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    def check(): Unit = {
      refreshMv(view)
      assertMvCorrect(view, query)
      val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(view))
      steps.filter(_.stepName == "projection_cdf_prefix_compare").map(_.detail).toList match {
        case List(predicate) => predicate should include("`event_time`")
        case other           => fail(s"Expected exactly one full comparison, found $other")
      }
    }
    sql("DELETE FROM np_times WHERE id < 120000")
    check()
    sql("DELETE FROM np_times WHERE id % 2 = 0")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(r =>
        r.viewName.endsWith(view) &&
          r.stepName == "projection_cdf_prefix_counts"
      )
      .map(_.detail)
      .toSet shouldBe
      Set("candidates=2;matched=true", "candidates=2;matched=false")
  }

  it("keeps float identities when replacing a bucket shared by the two signs of zero") {
    sql("CREATE TABLE readings(id INT, d DOUBLE, f FLOAT) USING DELTA")
    sql("""INSERT INTO readings VALUES
          |(1,CAST('-0.0' AS DOUBLE),CAST('0.0' AS FLOAT)),
          |(2,CAST('0.0' AS DOUBLE),CAST('-0.0' AS FLOAT)),
          |(3,CAST('NaN' AS DOUBLE),NULL),(4,NULL,CAST('NaN' AS FLOAT))""".stripMargin)
    val query = "SELECT d,f FROM readings"
    sql(s"CREATE MATERIALIZED VIEW projected_readings REFRESH POLICY INCREMENTAL STRICT AS $query")
    def bits(q: String) = spark.sql(q).collect().toSeq.map { row =>
      (
        Option(row.getAs[java.lang.Double]("d")).map(v => java.lang.Double.doubleToRawLongBits(v)),
        Option(row.getAs[java.lang.Float]("f")).map(v => java.lang.Float.floatToRawIntBits(v))
      )
    }
    bits(query) should contain((Some(Long.MinValue), Some(0)))
    def check(): Unit = {
      refreshMv("projected_readings")
      bits("SELECT d,f FROM projected_readings") should contain theSameElementsAs bits(query)
    }
    sql("UPDATE readings SET d=CAST('0.0' AS DOUBLE), f=CAST('-0.0' AS FLOAT) WHERE id=1")
    check()
    sql("DELETE FROM readings WHERE id IN (2,3)")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("projected_readings") && r.stepName == "projection_cdf_net") shouldBe 2
  }

  it("reconciles the entire SQL equality class in an unbounded floating-point replacement") {
    val name = "float_groups"
    sql(
      s"CREATE TABLE $name USING DELTA AS SELECT CAST(txt AS DOUBLE) d FROM VALUES ('-0.0'),('-0.0'),('0.0'),('NaN'),(NULL) AS v(txt)"
    )
    val table   = io.delta.tables.DeltaTable.forName(spark, name)
    val version = table.history(1).select("version").head().getLong(0)
    val path    = table.detail().select("location").head().getString(0)
    val signed = spark.sql("""SELECT CAST(txt AS DOUBLE) d, CAST(w AS DECIMAL(38,0)) AS openivm_multiplicity
                              |FROM VALUES ('-0.0',-1),('0.0',1),('NaN',-1) AS v(txt,w)""".stripMargin)
    NetProjection.write(NetProjection.consolidated(signed), name, path, version)((_, _) => None)
    val rows = spark.table(name).collect().toSeq
    rows.count(_.isNullAt(0)) shouldBe 1
    rows.filterNot(_.isNullAt(0)).map(r => java.lang.Double.doubleToRawLongBits(r.getDouble(0))) should
      contain theSameElementsAs Seq(Long.MinValue, 0L, 0L)
  }

  it("consolidates change rows when Spark drops the grouping columns") {
    val signed = spark.sql(
      "SELECT * FROM VALUES (1,0.5D,1L),(1,0.5D,1L),(2,0.5D,1L),(2,0.5D,-1L) AS v(k,d,openivm_multiplicity)"
    )
    spark.conf.set("spark.sql.retainGroupColumns", "false")
    val net =
      try NetProjection.consolidated(signed)
      finally spark.conf.unset("spark.sql.retainGroupColumns")
    net.collect().toSeq shouldBe Seq(org.apache.spark.sql.Row(1, 0.5d, 2L))
  }

  it("reconciles all exact rows in a changed hash bucket and keeps large change sets relational") {
    sql("CREATE TABLE names(id BIGINT, a STRING, b STRING) USING DELTA")
    // xxhash64 skips NULL inputs. Only the first tuple changes.
    sql("INSERT INTO names VALUES (1,NULL,'x'), (2,'x',NULL), (3,'x',NULL), (4,NULL,NULL)")
    sql("INSERT INTO names SELECT id+10,cast(id AS STRING),'big' FROM range(150001)")
    val q = "SELECT a,b FROM names"
    sql(s"CREATE MATERIALIZED VIEW pairs REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv("pairs")
      assertMvCorrect("pairs", q)
    }
    sql("UPDATE names SET b='y' WHERE id=1")
    check()
    sql("DELETE FROM names WHERE id BETWEEN 10 AND 10010")
    check()
    sql("DELETE FROM names WHERE id>=10")
    check()
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("pairs"))
    steps.count(_.stepName == "signed_projection_replace") shouldBe 2
    steps.count(_.stepName == "projection_cdf_net") shouldBe 3
  }

  it("preserves duplicate delivery counts when updates cancel after projection or remove only some copies") {
    sql("CREATE TABLE feed(id INT, k STRING, v INT) USING DELTA")
    sql("INSERT INTO feed VALUES(1, NULL, 1), (2, NULL, 1), (3, 'a', 1), (4, 'A', 1), (5, 'b', 0)")
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    val q      = "SELECT lower(k) AS label FROM feed WHERE v>0"
    sql(s"CREATE MATERIALIZED VIEW labels $policy AS $q")
    val counts = "SELECT label, COUNT(*) AS n FROM labels GROUP BY label"
    sql(s"CREATE MATERIALIZED VIEW totals $policy AS $counts")
    def check(): Unit = {
      refreshMv("labels")
      refreshMv("totals")
      assertMvCorrect("labels", q)
      assertMvCorrect("totals", counts)
    }
    sql("UPDATE feed SET k=upper(k), v=v+1 WHERE id<>5")
    check()
    sql("UPDATE feed SET k='B' WHERE id IN (1, 3)")
    sql("UPDATE feed SET v=1 WHERE id=5")
    check()
    sql("UPDATE feed SET v=0 WHERE id IN (1, 3)")
    sql("DELETE FROM feed WHERE id=2")
    check()
    sql("UPDATE feed SET k='b' WHERE id=5")
    sql("INSERT INTO feed VALUES (6, 'b', 1), (7, 'B', 1), (8, NULL, 2)")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("labels") && r.stepName == "projection_cdf_net") shouldBe 4
  }
}

class NetProjectionTerminalCdfSpec extends IvmParitySpecBase("terminal-projection") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey   -> "true",
    AppendOnlyProjection.EnabledKey -> "true",
    "spark.sql.shuffle.partitions"  -> "4"
  )

  it("balances a small feed before shuffling and preserves mixed signs and NULLs") {
    sql("CREATE TABLE small_images(id INT, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql("INSERT INTO small_images VALUES (1,1),(1,1),(2,2),(NULL,3)")
    sql("DELETE FROM small_images WHERE id=2")
    val session = spark.newSession()
    session.conf.set("spark.sql.adaptive.enabled", "false")
    val frame = session.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", 1)
      .option("endingVersion", 2)
      .table("small_images")
    val feed    = org.openivm.spark.common.ChangeFeedStatistics.sized(session, frame)
    var bytes   = 0L
    val reduced = NetProjection.withoutCancelledImages(feed, Seq("id", "v"), b => bytes = b)
    bytes should be > 0L
    reduced.queryExecution.executedPlan.exists(_.nodeName == "Exchange") shouldBe false
    val ids = reduced.select("id").collect().map(_.get(0)).toSeq
    ids should contain theSameElementsAs Seq[Any](1, 1, null)
    session.conf.set("spark.sql.files.openCostInBytes", bytes - 1L)
    val regular = NetProjection.withoutCancelledImages(feed, Seq("id", "v"), _ => fail("over budget"))
    regular.queryExecution.executedPlan.exists(_.nodeName == "Exchange") shouldBe true
    regular.select("id").collect().map(_.get(0)).toSeq should contain theSameElementsAs ids
  }

  it("cancels identical collated bytes and NULLs but not spelling changes, signed zero or excess copies") {
    val label = if (spark.version.startsWith("4.")) "label COLLATE UTF8_LCASE" else "label"
    val feed = sql(
      s"""SELECT tag, $label AS spelling, CAST(v AS DOUBLE) AS value, _change_type FROM VALUES
         | (1, 'A', '1', 'delete'), (2, 'a', '1', 'insert'),
         | (3, 'b', '-0.0', 'update_preimage'), (4, 'b', '0.0', 'update_postimage'),
         | (5, NULL, NULL, 'delete'), (6, NULL, NULL, 'insert'),
         | (7, 'c', '2', 'delete'), (8, 'c', '2', 'insert'),
         | (9, 'd', '3', 'delete'), (10, 'd', '3', 'insert'), (11, 'd', '3', 'insert')
         | AS changes(tag, label, v, _change_type)""".stripMargin
    )
    val reduced  = NetProjection.withoutCancelledImages(feed, Seq("spelling", "value")).select("tag")
    val expected = feed.where("tag NOT BETWEEN 5 AND 8").select("tag")
    reduced.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(reduced).count() shouldBe 0L
  }

  it("reuses complete net probes and never uses a prefix of a large feed") {
    sql("CREATE TABLE probe_images(id BIGINT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql("INSERT INTO probe_images VALUES (1),(1),(NULL)")
    sql("DELETE FROM probe_images")
    sql("INSERT INTO probe_images SELECT id FROM range(1000)")
    def probe(start: Int, end: Int) = {
      val frame = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", start)
        .option("endingVersion", end)
        .table("probe_images")
      val feed = org.openivm.spark.common.ChangeFeedStatistics.sized(spark, frame)
      ClockedCdf.probeImages(feed, Seq("id"), RefreshProfile.NoOp)
    }
    def local(rows: org.apache.spark.sql.DataFrame) =
      rows.queryExecution.analyzed.isInstanceOf[org.apache.spark.sql.catalyst.plans.logical.LocalRelation]
    val inserts = probe(1, 1)
    local(inserts) shouldBe true
    inserts.select("id").collect().map(_.get(0)).toSeq should contain theSameElementsAs Seq[Any](1L, 1L, null)
    inserts.where("_change_type='insert'").count() shouldBe 3L
    val removed = probe(1, 2)
    local(removed) shouldBe true
    removed.count() shouldBe 0L
    val large = probe(3, 3)
    local(large) shouldBe false
    large.select("id").distinct().count() shouldBe 1000L
  }

  it("stages an unpacked net once and retains the complete signed bag beyond the local budget") {
    val raw = sql("""SELECT IF(id % 10 = 0, NULL, id % 10) id, 'insert' _change_type FROM range(1000)
                    |UNION ALL
                    |SELECT IF(id % 10 = 0, NULL, id % 10), 'delete' FROM range(200)
                    |UNION ALL SELECT 99, 'delete' FROM range(3)
                    |UNION ALL SELECT 100, 'insert' FROM range(3)
                    |UNION ALL SELECT 100, 'delete' FROM range(3)""".stripMargin)
    val expected = raw.where("id IS NULL OR id <> 100")
    val visited  = spark.sparkContext.longAccumulator("net-probe-input-rows")
    val counted = raw.queryExecution.toRdd.map { row =>
      visited.add(1L)
      row.copy()
    }
    val feed    = org.apache.spark.sql.openivm.StreamingDatasetAccess.fromInternalRows(spark, counted, raw.schema)
    val held    = spark.sparkContext.getPersistentRDDs.keySet
    val staging = new AgedCdf
    try {
      val rows = ClockedCdf.probeImages(feed, Seq("id"), RefreshProfile.NoOp, Some(staging))
      rows.queryExecution.analyzed
        .isInstanceOf[org.apache.spark.sql.catalyst.plans.logical.LocalRelation] shouldBe false
      visited.value shouldBe 1209L
      rows.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(rows).count() shouldBe 0L
      rows.count() shouldBe 1203L
      visited.value shouldBe 1209L
      val empty = ClockedCdf.probeImages(
        raw.where("id < 0"),
        Seq("id"),
        RefreshProfile.NoOp,
        Some(staging)
      )
      empty.queryExecution.analyzed
        .isInstanceOf[org.apache.spark.sql.catalyst.plans.logical.LocalRelation] shouldBe true
      empty.count() shouldBe 0L
    } finally staging.release()
    spark.sparkContext.getPersistentRDDs.keySet shouldBe held
  }

  it("avoids a shuffle only for bounded changes and counts every occurrence of a feed") {
    sql("CREATE TABLE parcels(id INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql("INSERT INTO parcels VALUES (1),(1),(2),(NULL)")
    val frame = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", 1)
      .option("endingVersion", 1)
      .table("parcels")
    val feed    = org.openivm.spark.common.ChangeFeedStatistics.sized(spark, frame).select("id")
    var bytes   = 0L
    val reduced = CompactCdfWrite.forGrouping(feed, b => bytes = b)
    bytes should be > 0L
    val cost      = "spark.sql.files.openCostInBytes"
    val adaptive  = "spark.sql.adaptive.enabled"
    val originals = Seq(cost, adaptive).map(k => k -> spark.conf.get(k))
    try {
      spark.conf.set(adaptive, "false")
      val groups = reduced.groupBy("id").count()
      groups.queryExecution.executedPlan.exists(_.nodeName == "Coalesce") shouldBe true
      groups.queryExecution.executedPlan.exists(_.nodeName == "Exchange") shouldBe false
      groups.collect().toSeq should contain theSameElementsAs feed.groupBy("id").count().collect().toSeq

      def unchanged(rows: org.apache.spark.sql.DataFrame): Unit =
        (CompactCdfWrite.forGrouping(rows, _ => ()) eq rows) shouldBe true

      unchanged(frame)
      unchanged(feed.union(spark.range(1).selectExpr("cast(id as int) AS id")))
      unchanged(feed.crossJoin(feed))
      spark.conf.set(cost, bytes)
      unchanged(feed.union(feed))
      spark.conf.set(cost, bytes - 1L)
      unchanged(feed)
      spark.conf.get("spark.sql.shuffle.partitions") shouldBe "4"
    } finally originals.foreach { case (k, v) => spark.conf.set(k, v) }
  }

  it("folds signed changes into a small terminal bag until a downstream consumer is created") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE deliveries(id INT, k STRING, d DOUBLE) USING DELTA")
    sql("""INSERT INTO deliveries VALUES (1,NULL,1D),(2,NULL,1D),(3,'x',CAST('-0.0' AS DOUBLE)),
      | (4,'x',CAST('0.0' AS DOUBLE)),(5,'a',NULL),(6,'A',NULL)""".stripMargin)
    val query = "SELECT lower(k) label, d FROM deliveries"
    sql(s"CREATE MATERIALIZED VIEW labels $policy AS $query")
    val path = mvDataLocation("labels")
    val log  = org.openivm.spark.common.DeltaTableVersion.deltaLogOption(spark, path).get
    def folds = RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("labels") && r.stepName == "terminal_projection_fold")
    def check(dml: String): Unit = {
      sql(dml)
      refreshMv("labels")
      assertMvCorrect("labels", query)
    }
    val snapshot = log.update()
    val checksum = snapshot.checksumOpt.isDefined
    sql("CACHE TABLE labels")
    try check("DELETE FROM deliveries WHERE id=2")
    finally sql("UNCACHE TABLE IF EXISTS labels")
    if (checksum) {
      val committed = log.update()
      committed.version shouldBe snapshot.version + 1L
      val changes = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", committed.version)
        .load(path)
      changes.filter("_change_type='delete'").count() shouldBe 6L
      changes.filter("_change_type='insert'").count() shouldBe 5L
      RefreshProfileCatalog
        .scanAll(spark)
        .count(r => r.viewName.endsWith("labels") && r.stepName == "terminal_file_replacement") shouldBe 1
    }
    if (spark.version.startsWith("4.")) assert(checksum)
    if (checksum) folds shouldBe 1
    val zeros = spark
      .sql("SELECT d FROM labels WHERE label='x'")
      .collect()
      .map(row => java.lang.Double.doubleToRawLongBits(row.getDouble(0)))
    zeros.toSeq should contain theSameElementsAs Seq(Long.MinValue, 0L)
    check("UPDATE deliveries SET k=upper(k) WHERE id=5")
    check("UPDATE deliveries SET k='X', d=NULL WHERE id IN (1,6)")
    val before = folds
    val child  = "SELECT label, COUNT(*) n FROM labels GROUP BY label"
    sql(s"CREATE MATERIALIZED VIEW counts $policy AS $child")
    check("DELETE FROM deliveries WHERE id=3")
    refreshMv("counts")
    folds shouldBe before
    assertMvCorrect("counts", child)
  }

  it("plans the changes of many renamed text columns without multiplying their constraints") {
    def constraints(n: Int): Int = {
      val texts = (0 until n).map(i => s"c$i")
      val rows = spark
        .range(1)
        .selectExpr(("'insert' AS _change_type" +: texts.map(c => s"CAST(id AS STRING) AS $c")) :+ "id AS k": _*)
        .localCheckpoint()
      val renamed = NetProjection
        .withoutCancelledImages(rows, "k" +: texts)
        .selectExpr(("k" +: texts).map(c => s"$c AS new_$c"): _*)
      // What a node derives before it drops the constraints on columns it does not return.
      renamed.queryExecution.optimizedPlan.collect { case node =>
        node.getClass.getMethod("validConstraints").invoke(node).asInstanceOf[ExpressionSet].size
      }.sum
    }
    val (few, many) = (constraints(6), constraints(12))
    withClue(s"$few constraints for 6 columns, $many for 12: ")(many should be < few * 4)
  }
}
