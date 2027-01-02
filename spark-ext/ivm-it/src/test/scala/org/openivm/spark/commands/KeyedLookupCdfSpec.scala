package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.plans.LeftSemi
import org.apache.spark.sql.catalyst.plans.logical.{Join, Window}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaSourcePolicy,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  RefreshPolicy,
  RefreshTypeCode,
  RetainedDeltaRows
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class KeyedLookupCdfSpec extends IvmParitySpecBase("keyed-lookups") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                        -> "false",
    "spark.openivm.profile.refresh"                             -> "true",
    "spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true"
  )

  private def checkProfile(view: String, step: String, rounds: Int): Unit = {
    val steps = sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .filter(_.getAs[String]("view_name").endsWith(view))
      .map(_.getAs[String]("step_name"))
    steps.count(_ == step) shouldBe rounds
    steps should not contain "execute_full_refresh_writer"
  }

  it("restricts the input of a digest rank without splitting the history read by a lag") {
    val input = """SELECT * FROM VALUES ('a',1,10),('a',1,20),('a',2,30),('z',1,40),(NULL,1,50)
                  | AS events(owner, version, stamp)
                  | UNION ALL SELECT 'other', CAST(id AS INT), 0 FROM range(4096)""".stripMargin
    val ranked = s"""SELECT owner, version, stamp FROM (
                    | SELECT *, row_number() OVER (PARTITION BY owner, version ORDER BY stamp DESC) AS rn
                    | FROM ($input)) r WHERE rn = 1""".stripMargin
    def query(history: String) = sql(
      s"""SELECT md5(cast(concat(coalesce(f.owner, 'missing'), '-',
         | coalesce(cast(f.version AS STRING), 'missing')) AS STRING)) AS digest,
         | f.owner, f.version, f.stamp, d.label
         |FROM ($history) f LEFT JOIN (VALUES ('a','x'),('a','y')) d(id,label) ON f.owner = d.id
         |LEFT JOIN (VALUES (1), (2)) o(k) ON f.version = o.k""".stripMargin
    )
    val keys = sql(
      "SELECT md5('a-1') digest, 'a' owner, 1 version UNION ALL SELECT md5('missing-1'), NULL, 1 " +
        "UNION ALL SELECT md5('a-1'), 'z', 1"
    )
    val current = query(ranked)
    val selected = MvCommandHelper.withSessionConf(spark, Map(UnionRepairKeys.PrefilterInputBytesKey -> "1")) {
      keys.persist()
      try UnionRepairKeys.restrict(current, keys, rankedLookup = true)
      finally keys.unpersist(blocking = true)
    }
    val probe      = selected.queryExecution.analyzed.collect { case Join(left, _, LeftSemi, _, _) => left }.head
    val candidates = StreamingDatasetAccess.ofRows(spark, probe)
    candidates.count() should be < 512L
    candidates.where("owner = 'z'").count() shouldBe 1L
    val expected = current.where("version = 1 AND (owner = 'a' OR owner IS NULL)")
    selected.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(selected).count() shouldBe 0L
    def rankInput(rows: org.apache.spark.sql.DataFrame): Long = {
      val child = rows.queryExecution.analyzed.collect { case w: Window => w.child }.last
      StreamingDatasetAccess.ofRows(spark, child).count()
    }
    rankInput(selected) shouldBe 3L

    val history = query(s"""SELECT owner, version, lag(stamp) OVER (PARTITION BY owner ORDER BY version) AS stamp
                           | FROM ($ranked)""".stripMargin)
    val byOwner = UnionRepairKeys.restrict(history, sql("SELECT 'a' owner"), rankedLookup = true)
    val days    = history.where("owner = 'a'")
    byOwner.exceptAll(days).count() shouldBe 0L
    days.exceptAll(byOwner).count() shouldBe 0L
    rankInput(byOwner) shouldBe 3L
    val byDay = UnionRepairKeys.restrict(history, sql("SELECT 'a' owner, 2 version"), rankedLookup = true)
    val last  = days.where("version = 2")
    byDay.exceptAll(last).count() shouldBe 0L
    last.exceptAll(byDay).count() shouldBe 0L
  }

  it("repairs a non-null fact key when a dimension also deletes unmatched NULL keys") {
    val view = "nkg_lookup_mv"
    sql("CREATE TABLE nkg_fact (owner_key STRING NOT NULL, item INT) USING DELTA")
    sql("CREATE TABLE nkg_instance (owner_key STRING, label STRING) USING DELTA")
    sql("CREATE TABLE nkg_service (owner_key STRING, name STRING) USING DELTA")
    sql("INSERT INTO nkg_fact VALUES ('a', 1), ('a', 1), ('b', 2), ('c', 3)")
    sql("INSERT INTO nkg_instance VALUES ('a', 'old'), ('b', 'keep'), (NULL, 'one'), (NULL, 'two')")
    // Exceed the 1 MiB hashed predicate budget so the repair uses a MERGE, not a slice overwrite.
    sql("INSERT INTO nkg_instance SELECT concat('unused-', id), 'old' FROM range(131073)")
    sql("INSERT INTO nkg_service VALUES ('a', 'first'), ('c', 'last')")
    val query = """SELECT md5(concat(f.owner_key, '-', cast(f.item AS STRING))) AS digest,
                  |       f.owner_key, f.item, i.label, s.name
                  |FROM nkg_fact f
                  |LEFT JOIN nkg_instance i ON f.owner_key = i.owner_key
                  |LEFT JOIN nkg_service s ON f.owner_key = s.owner_key""".stripMargin
    val vectors  = "spark.databricks.delta.properties.defaults.enableDeletionVectors"
    val previous = spark.conf.getOption(vectors)
    spark.conf.set(vectors, "true")
    try sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    finally previous.fold(spark.conf.unset(vectors))(spark.conf.set(vectors, _))
    sql("DELETE FROM nkg_instance WHERE owner_key IS NULL OR label = 'old'")
    refreshMv(view)
    assertMvCorrect(view, query)
    checkProfile(view, "digest_key_repair", 1)
    checkProfile(view, "clocked_slice_relational", 1)
    DeltaLog.forTable(spark, mvDataLocation(view)).update().allFiles.where("deletionVector IS NOT NULL").count() should
      be > 0L
  }

  it("repairs every matching row in a digest group when chained left lookups change") {
    val view = "digest_lookup_mv"
    sql("CREATE TABLE fact (id STRING, sub STRING, code INT) USING DELTA")
    sql("CREATE TABLE owner (sub STRING, id INT) USING DELTA")
    // The second update crosses the small-log bound. Both aliases of this dimension
    // must switch to the normal snapshot scan while the other inputs can remain pinned.
    sql("CREATE TABLE mapping (id INT, label STRING) USING DELTA TBLPROPERTIES ('delta.checkpointInterval'='3')")
    sql("INSERT INTO fact VALUES ('a','S',9),('A','s',8),('a','S',9),(NULL,NULL,3),('held','z',7)")
    sql("INSERT INTO owner VALUES ('s',1),('z',4),(NULL,3)")
    sql("INSERT INTO mapping VALUES (1,'one'),(3,'three'),(4,'four'),(9,'nine')")
    val query = """SELECT md5(lower(f.id)) AS digest, f.code, b.label AS mapped, c.label AS direct
       | FROM fact f
       | LEFT JOIN owner d ON lower(f.sub) <=> d.sub
       | LEFT JOIN mapping b ON d.id = b.id
       | LEFT JOIN mapping c ON f.code = c.id""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    meta.properties.contains(ClockedCdf.Property) shouldBe true
    val plan = sql(query).queryExecution.analyzed
    ClockedCdf.admit(spark, RefreshPolicy.Auto, query, plan, meta.sourceTables) shouldBe None
    val version = mvDataVersion(view)
    def check(): Unit = {
      refreshMv(view)
      assertMvCorrect(view, query)
    }
    sql("INSERT INTO mapping VALUES (1,'another'),(3,'three'),(8,'eight')")
    check()
    sql("UPDATE owner SET id = 2 WHERE sub = 's'")
    sql("DELETE FROM mapping WHERE id = 1")
    sql("INSERT INTO mapping VALUES (2,'two')")
    check()
    sql("DELETE FROM owner WHERE sub IS NULL")
    sql("UPDATE fact SET id = 'moved' WHERE code = 8")
    check()
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation(view))
    changes.where("digest = md5('held')").count() shouldBe 0L
    checkProfile(view, "digest_key_repair", 3)
  }

  it("binds a projected EXISTS to the locked lookup and preserves its outer reference") {
    val query = """SELECT e.id,
      | CASE WHEN EXISTS (SELECT 1 FROM default.cut_lookup d WHERE d.k = e.id) THEN 1 ELSE 0 END AS hit
      | FROM default.cut_events e""".stripMargin
    val tables = Map(
      "default.cut_events" -> sql("SELECT * FROM VALUES (1), (2) AS t(id)"),
      "default.cut_lookup" -> sql("SELECT * FROM VALUES (1), (1), (NULL) AS t(k)")
    )
    val plan = AppendOnlyProjection.analyzeWithResolvedSources(spark, query, tables).get
    val rows = StreamingDatasetAccess.ofRows(spark, plan).collect()
    rows.map(r => r.getInt(0) -> r.getInt(1)).toMap shouldBe Map(1 -> 1, 2 -> 0)
    rows.length shouldBe 2
  }

  it("preserves membership repair through a reordered and renamed contract projection") {
    val view = "kl_contract_mv"
    sql("CREATE TABLE kl_contract_events (owner STRING, k INT) USING DELTA")
    sql("CREATE TABLE kl_contract_lookup (k INT) USING DELTA")
    sql("INSERT INTO kl_contract_events VALUES ('a',1),('a',1),('b',2),('stable',NULL)")
    sql("INSERT INTO kl_contract_lookup VALUES (1),(1)")
    val inner = """SELECT f.owner, CASE WHEN EXISTS
                  | (SELECT 1 FROM default.kl_contract_lookup d WHERE d.k = f.k) THEN 1 ELSE 0 END AS hit
                  | FROM default.kl_contract_events f""".stripMargin
    val query = s"SELECT t.hit AS matched, t.owner AS account FROM ($inner) AS t"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect(view, query)
    sql("UPDATE kl_contract_lookup SET k=2 WHERE k=1")
    refreshMv(view)
    assertMvCorrect(view, query)
    checkProfile(view, "membership_key_repair", 1)
    val sources = Seq("default.kl_contract_events", "default.kl_contract_lookup")
    val changed = s"SELECT t.hit + 1 AS matched, t.owner AS account FROM ($inner) AS t"
    ClockedCdf.prepare(spark, changed, sql(changed).queryExecution.analyzed, sources) shouldBe None
  }

  it("uses both change images for projected existence checks without multiplying facts") {
    val view = "projected_membership_mv"
    sql("CREATE TABLE events (id STRING, a INT, b INT) USING DELTA")
    sql("CREATE TABLE lookup_a (k INT, v INT) USING DELTA")
    sql("CREATE TABLE lookup_b (k INT) USING DELTA")
    sql("INSERT INTO events VALUES ('x',1,NULL),('x',1,NULL),('y',2,3),('stable',9,9),(NULL,NULL,3)")
    sql("INSERT INTO lookup_a VALUES (1,1),(1,2),(9,2),(NULL,1)")
    sql("INSERT INTO lookup_b VALUES (3),(9)")
    val query = """SELECT f.id,
       | CASE WHEN EXISTS (SELECT 1 FROM default.lookup_a d WHERE d.k = f.a) THEN f.a ELSE -1 END AS resolved,
       | EXISTS (SELECT 1 FROM default.lookup_b d WHERE f.b <=> d.k) AS found
       | FROM default.events f""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    meta.properties.contains(ClockedCdf.Property) shouldBe true
    val version = mvDataVersion(view)
    def check(): Unit = {
      refreshMv(view)
      assertMvCorrect(view, query)
    }
    sql("DELETE FROM lookup_a WHERE v = 1")
    sql("INSERT INTO lookup_b VALUES (NULL)")
    check()
    sql("UPDATE lookup_a SET k = 2 WHERE k = 1")
    check()
    sql("UPDATE events SET id = 'moved', b = 9 WHERE id = 'y'")
    sql("DELETE FROM lookup_b WHERE k = 3")
    check()
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation(view))
    changes.where("id = 'stable'").count() shouldBe 0L
    checkProfile(view, "membership_key_repair", 3)
    val noKey = "SELECT EXISTS (SELECT 1 FROM lookup_a d WHERE d.k = f.a) AS found FROM events f"
    ClockedCdf.prepare(
      spark,
      noKey,
      sql(noKey).queryExecution.analyzed,
      meta.sourceTables.filterNot(_.endsWith("lookup_b"))
    ) shouldBe None
  }

  it("scopes ranked lookup changes to their keys and propagates a NOT IN null blocker") {
    checkExclusion("id NOT IN (SELECT id FROM latest)")
  }

  it("preserves correlated exclusion and an independent NULL blocker") {
    checkExclusion("""NOT EXISTS (SELECT 1 FROM latest c WHERE c.id = i.id)
                     | AND NOT EXISTS (SELECT 1 FROM latest c WHERE c.id IS NULL)""".stripMargin)
  }

  private def checkExclusion(exclusion: String): Unit = {
    val scope  = if (exclusion.contains("NOT EXISTS")) "exists" else "not_in"
    val view   = s"membership_$scope"
    val owners = s"owners_$scope"
    val items  = s"items_$scope"
    sql(s"CREATE TABLE $owners (id STRING, label STRING, revision INT) USING DELTA")
    sql(s"CREATE TABLE $items (id STRING, other INT) USING DELTA")
    sql(s"INSERT INTO $owners VALUES ('x','first',1),('x','second',2),('stable','ok',1)")
    sql(s"INSERT INTO $items VALUES ('a',1),('a',2),('b',3),('x',4),(NULL,5)")
    val query = s"""WITH ranked AS (
      | SELECT id, label, row_number() OVER (PARTITION BY id ORDER BY revision DESC NULLS LAST, label ASC NULLS LAST) AS rn
      | FROM default.$owners
      |), latest AS (SELECT id, label FROM ranked WHERE rn = 1),
      | hints AS (SELECT DISTINCT id, NULL AS label FROM default.$items i
      | WHERE id IS NOT NULL AND $exclusion),
      | known AS (SELECT * FROM latest UNION DISTINCT SELECT * FROM hints),
      | missing AS (SELECT 'default' AS id, NULL AS label
      | WHERE NOT EXISTS (SELECT 1 FROM known WHERE id = 'default')),
      | merged AS (SELECT * FROM known UNION DISTINCT SELECT * FROM missing)
      | SELECT id, coalesce(label, '?') AS value FROM merged SORT BY id""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    meta.refreshType shouldBe RefreshTypeCode.WindowPartition
    val plan = spark.sql(query).queryExecution.analyzed
    ClockedCdf.admit(spark, RefreshPolicy.Auto, query, plan, meta.sourceTables) shouldBe None
    def check(): Unit = {
      refreshMv(view)
      assertMvCorrect(view, query)
    }
    val version = mvDataVersion(view)
    sql(s"UPDATE $items SET other = 42 WHERE id = 'a'")
    check()
    mvDataVersion(view) shouldBe version
    sql(s"UPDATE $items SET id = 'new' WHERE other = 3")
    sql(s"UPDATE $owners SET label = 'changed' WHERE revision = 2")
    check()
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation(view))
    changes.where("id IN ('stable','a','default')").count() shouldBe 0L
    sql(s"INSERT INTO $owners VALUES (NULL,'blocker',1)")
    check()
    sql(s"INSERT INTO $items VALUES ('hidden',9)")
    check()
    sql(s"DELETE FROM $owners WHERE id IS NULL")
    sql(s"INSERT INTO $owners VALUES ('default','known',1)")
    check()
    sql(s"DELETE FROM $owners WHERE id = 'default' OR revision = 2")
    check()
    checkProfile(view, "keyed_membership_partitions", 6)
    checkProfile(view, "clocked_slice_empty", 1)
    checkProfile(view, "clocked_slice_replace", 5)

    if (exclusion.contains("NOT IN")) {
      // More key hashes than a bounded replacement can hold. The NULL suppresses
      // all new fallback rows, including keys outside the original change batch.
      sql(s"INSERT INTO $owners VALUES (NULL,'blocker',1)")
      sql(s"INSERT INTO $items SELECT CAST(id AS STRING), 11 FROM range(100000)")
      check()
      checkProfile(view, "clocked_slice_relational", 1)
    }

    def supports(q: String): Boolean =
      KeyedMembership.plan(spark, spark.sql(q).queryExecution.analyzed, meta.sourceTables).nonEmpty
    supports(query.replace("id IS NOT NULL AND ", "")) shouldBe false
    val syntheticFallback = s"""(SELECT id FROM default.$items UNION ALL
      | SELECT 'extra' AS id WHERE NOT EXISTS (SELECT 1 FROM default.$items WHERE id = 'extra')) i""".stripMargin
    supports(query.replace(s"FROM default.$items i", "FROM " + syntheticFallback)) shouldBe false
    if (exclusion.contains("NOT EXISTS")) {
      supports(query.replace("c.id = i.id", "c.id = 'other'")) shouldBe false
      supports(query.replace("c.id IS NULL", "c.label IS NULL")) shouldBe false
    }
    supports(query.replace(", label ASC NULLS LAST", "")) shouldBe false
    supports(query.replace("WHERE id = 'default'", "WHERE id = 'other'")) shouldBe false
  }

  it("keeps all latest ties through duplicate removal, invalid winners and partition rollback") {
    val view = "latest_units"
    sql("CREATE TABLE snapshots (id INT, part INT, stamp INT, uid INT, label STRING) USING DELTA")
    sql("""INSERT INTO snapshots VALUES (1,1,1,1,'x'),(2,2,1,2,'a'),
          |(3,2,1,2,' a '),(4,2,1,3,'b')""".stripMargin)
    val query = """WITH p AS (SELECT max(part) AS part FROM default.snapshots),
      | s AS (SELECT a.part, max(a.stamp) AS stamp FROM default.snapshots a
      | JOIN p ON a.part = p.part GROUP BY a.part)
      | SELECT DISTINCT t.uid, trim(t.label) AS label, t.part, t.stamp
      | FROM default.snapshots t JOIN s ON t.part = s.part AND t.stamp = s.stamp
      | WHERE t.uid > 0""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    meta.refreshType shouldBe RefreshTypeCode.GroupRecompute
    def check(dml: String, unchanged: Boolean = false): Unit = {
      val before = mvDataVersion(view)
      sql(dml)
      refreshMv(view)
      assertMvCorrect(view, query)
      if (unchanged) mvDataVersion(view) shouldBe before
    }
    val version = mvDataVersion(view)
    refreshMv(view)
    mvDataVersion(view) shouldBe version
    check("INSERT INTO snapshots VALUES (5,1,9,7,'old'),(6,NULL,9,7,'hidden')", unchanged = true)
    check("DELETE FROM snapshots WHERE id = 3", unchanged = true)
    check("UPDATE snapshots SET label = NULL WHERE id = 2")
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation(view))
    changes.where("uid = 3").count() shouldBe 0L
    check("INSERT INTO snapshots VALUES (7,2,2,5,'winner')")
    check("INSERT INTO snapshots VALUES (8,3,1,-1,'bad')")
    check("INSERT INTO snapshots VALUES (9,4,NULL,9,'no match')", unchanged = true)
    check("DELETE FROM snapshots WHERE id >= 7")
    check("DELETE FROM snapshots")
    checkProfile(view, "latest_distinct_snapshot", 8)

    def supports(q: String): Boolean =
      LatestDistinctSnapshot.plan(spark, spark.sql(q).queryExecution.analyzed, meta.sourceTables).nonEmpty
    supports(query.replace("max(a.stamp)", "min(a.stamp)")) shouldBe false
    supports(query.replace("a.part = p.part", "a.stamp = p.part")) shouldBe false
    supports(query.replace("WHERE t.uid > 0", "WHERE s.stamp > 0")) shouldBe false
  }

  it("keeps latest winners and partitions whose strings are not valid UTF-8") {
    val view = "latest_bytes"
    sql("CREATE TABLE stamped (part STRING, stamp STRING, id INT) USING DELTA")
    sql("INSERT INTO stamped VALUES ('p', 'a', 1)")
    val query = """WITH p AS (SELECT max(part) AS part FROM default.stamped),
      | s AS (SELECT a.part, max(a.stamp) AS stamp FROM default.stamped a
      | JOIN p ON a.part = p.part GROUP BY a.part)
      | SELECT DISTINCT t.id, hex(t.part) AS part, hex(t.stamp) AS stamp
      | FROM default.stamped t JOIN s ON t.part = s.part AND t.stamp = s.stamp
      | WHERE t.id > 0""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    def check(dml: String): Unit = {
      sql(dml)
      refreshMv(view)
      assertMvCorrect(view, query)
    }
    check("INSERT INTO stamped VALUES ('p', CAST(X'80' AS STRING), 2)")
    check("INSERT INTO stamped VALUES ('p', CAST(X'80' AS STRING), 3), ('p', CAST(X'81' AS STRING), 4)")
    check("INSERT INTO stamped VALUES (CAST(X'FF' AS STRING), CAST(X'C0' AS STRING), 5)")
    check("INSERT INTO stamped VALUES (CAST(X'FF' AS STRING), CAST(X'C0' AS STRING), 6)")
    check("DELETE FROM stamped WHERE id >= 5")
    checkProfile(view, "latest_distinct_snapshot", 5)

    // Integer keys still need the other strings in the change batch byte for byte.
    val notes = "latest_notes"
    val noteQuery = """WITH p AS (SELECT max(part) AS part FROM default.noted),
      | s AS (SELECT a.part, max(a.stamp) AS stamp FROM default.noted a
      | JOIN p ON a.part = p.part GROUP BY a.part)
      | SELECT DISTINCT hex(t.note) AS note
      | FROM default.noted t JOIN s ON t.part = s.part AND t.stamp = s.stamp
      | WHERE t.part > 0""".stripMargin
    sql("CREATE TABLE noted (part INT, stamp INT, note STRING) USING DELTA")
    sql("INSERT INTO noted VALUES (1, 1, 'a')")
    sql(s"CREATE MATERIALIZED VIEW $notes REFRESH POLICY INCREMENTAL STRICT AS $noteQuery")
    Seq(
      "INSERT INTO noted VALUES (1, 1, CAST(X'80' AS STRING))",
      "INSERT INTO noted VALUES (1, 1, CAST(X'81' AS STRING)), (1, 1, CAST(X'80' AS STRING))"
    ).foreach { dml =>
      sql(dml)
      refreshMv(notes)
      assertMvCorrect(notes, noteQuery)
    }
    checkProfile(notes, "latest_distinct_snapshot", 2)
  }

  private def latest(input: String, fields: String): String =
    s"""WITH p AS (SELECT max(part) AS part FROM $input),
       | s AS (SELECT a.part, max(a.stamp) AS stamp FROM $input a
       | JOIN p ON a.part = p.part GROUP BY a.part)
       | SELECT DISTINCT $fields
       | FROM $input t JOIN s ON t.part = s.part AND t.stamp = s.stamp
       | WHERE t.id > 0""".stripMargin

  it("applies a CDF subscription delete and append tied at an invalid UTF-8 winner") {
    val src = "kl_tied"
    val mv  = "kl_tied_mv"
    val key = "CAST(X'80' AS STRING)"
    sql(s"CREATE TABLE $src (part INT, stamp STRING, id INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,$key,1),(1,$key,2)")
    val query = latest(s"default.$src WITH ('changeFeedMode'='cdf')", "t.id")
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    val expected = latest(s"default.$src", "t.id")
    assertMvCorrect(mv, expected)
    sql(s"DELETE FROM $src WHERE id = 2")
    refreshMv(mv)
    assertMvCorrect(mv, expected)
    sql(s"INSERT INTO $src VALUES (1,$key,3)")
    refreshMv(mv)
    assertMvCorrect(mv, expected)
    checkProfile(mv, "latest_distinct_snapshot", 2)
  }

  it("projects the original bytes of a CDF subscription payload with integer winner keys") {
    val src = "kl_notes"
    val mv  = "kl_notes_mv"
    sql(s"CREATE TABLE $src (part INT, stamp INT, id INT, note STRING) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,1,1,'a')")
    val query = latest(s"default.$src WITH ('changeFeedMode'='cdf')", "hex(t.note) AS note")
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(s"INSERT INTO $src VALUES (1,1,2,CAST(X'80' AS STRING))")
    refreshMv(mv)
    assertMvCorrect(mv, latest(s"default.$src", "hex(t.note) AS note"))
    checkProfile(mv, "latest_distinct_snapshot", 1)
  }

  for (mode <- Seq("cdf", "log"))
    it(s"replays the byte-exact skipping $mode tail after the superseded append expires") {
      val src = s"kl_reset_$mode"
      val mv  = s"${src}_mv"
      sql(s"CREATE TABLE $src (part INT, stamp INT, id INT, note STRING) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,1,1,'a')")
      val input = s"default.$src WITH ('changeFeedMode'='$mode','skipChangeCommits'='true')"
      val query = latest(input, "hex(t.note) AS note")
      val hash  = "13f140c62070c1fc33dc64e67446f346"
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
      def refreshId =
        sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("refresh_id")
      def files   = spark.table(src).inputFiles.toSet
      val initial = files
      sql(s"INSERT INTO $src VALUES (1,1,2,'old')")
      val superseded = files -- initial
      sql(s"INSERT OVERWRITE TABLE $src VALUES (2,2,3,'b')")
      sql(s"INSERT INTO $src VALUES (2,2,4,CAST(X'80' AS STRING))")
      superseded should not be empty
      files.intersect(superseded) shouldBe empty
      superseded.foreach(file => java.nio.file.Files.delete(java.nio.file.Paths.get(new java.net.URI(file))))
      val reset = refreshId
      assertMvCorrect(mv, latest(s"default.$src", "hex(t.note) AS note"))
      sql(s"DELETE FROM $src WHERE id = 4")
      sql(s"INSERT INTO $src VALUES (2,2,5,CAST(X'81' AS STRING))")
      val tail = refreshId
      assertMvCorrect(mv, "SELECT * FROM VALUES ('62'),('80'),('81') AS t(note)")
      sql(s"INSERT INTO $src VALUES (3,3,6,'later')")
      Seq(reset, tail).foreach { id =>
        val expected = RefreshEvidence.expected(spark, mv, id)
        val actual   = RefreshEvidence.actual(spark, mv, id)
        actual.exceptAll(expected).count() shouldBe 0L
        expected.exceptAll(actual).count() shouldBe 0L
      }
    }

  it("rejects a decoded latest-distinct history before repairing its lagging cursor") {
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.CatalogBackendKey -> "delta")) {
      val src = "kl_legacy"
      val mv  = "kl_legacy_mv"
      sql(s"CREATE TABLE $src (part INT, stamp INT, id INT, note STRING) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,1,1,CAST(X'EFBFBD' AS STRING))")
      val input = s"default.$src WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')"
      val body  = latest(input, "hex(t.note) AS note")
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $body")
      val id      = spark.sessionState.sqlParser.parseTableIdentifier(mv)
      def meta    = MvCatalog.lookup(spark, id).get
      val created = meta
      val source  = created.sourceTables.head
      val query   = sql(created.querySql).queryExecution.analyzed
      sql(s"INSERT INTO $src VALUES (1,1,2,CAST(X'80' AS STRING))")
      // The old subscription appended through the standard reader. DISTINCT hides the second replacement character.
      val schemas = MvCommandHelper.collectSourceSchemas(query)._2
      val end     = CdfCreateSnapshots.capture(spark, created.sourceTables, schemas, Nil, query)
      val program = DeltaInputs.program(spark, created.querySql, query, created.sourceTables, Some(created))
      val target  = DeltaLog.forTable(spark, created.location).update()
      val legacy  = DeltaInputs.collect(spark, created, query, end, None, program, target)
      val cursor =
        MvMetadata.changeWatermarkProperties(Map(source -> ChangeWatermark.DeltaVersion(end.versions(source))))
      MvCatalog.updateProperties(
        spark,
        id,
        created.properties.updated(DeltaSourcePolicy.Property, legacy.encoded) ++ cursor
      )
      RetainedDeltaRows.committed(spark, mv)
      CdfWatermarkCatalog.removeForView(spark, mv)
      sql(s"INSERT INTO $src VALUES (1,1,3,CAST(X'80' AS STRING))")
      val before = meta
      intercept[IllegalArgumentException](refreshMv(mv)).getMessage should include("latest-distinct CDF history")
      meta shouldBe before
      CdfWatermarkCatalog.get(spark, mv, source) shouldBe None
      RetainedDeltaRows.pending(spark, mv) shouldBe None
      mvDataVersion(mv) shouldBe before.lastVersion
      assertMvCorrect(mv, "SELECT 'EFBFBD' AS note")
    }
  }
}
