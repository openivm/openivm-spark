package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.sql.catalyst.plans.LeftOuter
import org.apache.spark.sql.catalyst.plans.logical.{Deduplicate, Distinct, Join}
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.util.QueryExecutionListener
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  RefreshPolicy,
  RefreshProfileCatalog,
  RefreshTypeCode
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StrictOuterJoinCdfSpec extends IvmParitySpecBase("strict-outer-join") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(
      FeatureGate.StateSyncAsyncEnabledKey -> "false",
      FeatureGate.ProfileRefreshKey        -> "true",
      // The suite default turns broadcast off. Cover the sides a refresh may still broadcast.
      "spark.sql.autoBroadcastJoinThreshold" -> "10485760"
    )

  private val hash   = "0123456789abcdef0123456789abcdef"
  private val props  = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')"
  private val strict = s"$props REFRESH POLICY INCREMENTAL STRICT"
  private val zone   = "spark.sql.session.timeZone"

  private def guarded(view: String) =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def metadata(view: String) =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  private def changesAfter(view: String, version: Long) = spark.read
    .format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion", version + 1)
    .load(mvDataLocation(view))

  it("accepts the Spark 4 map-key collation default but rejects a changed policy before consuming the lookup") {
    val key  = "spark.sql.collation.allowInMapKeys"
    val view = "sjo_collation"
    sql("CREATE TABLE sjo_items (id INT) USING DELTA")
    sql("CREATE TABLE sjo_names (id INT, name STRING) USING DELTA")
    sql("INSERT INTO sjo_items VALUES (1),(2)")
    val body = "SELECT i.id, n.name FROM sjo_items i LEFT JOIN sjo_names n ON i.id=n.id"
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    sql("INSERT INTO sjo_names VALUES (1,'first')")
    def meta  = metadata(view)
    def state = (mvDataVersion(view), meta.changeWatermarks, CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables))
    val before = state
    MvCommandHelper.withSessionConf(spark, Map(key -> "true")) {
      intercept[WindowPartitionKeys.Unproven](guarded(view)).getMessage should include("Restore the baseline")
      state shouldBe before
    }
    val defaults = if (spark.version.startsWith("4.")) Map(key -> "false") else Map.empty[String, String]
    MvCommandHelper.withSessionConf(spark, defaults) {
      guarded(view).getAs[String]("reason") shouldBe "left_join_affected_keys"
      assertMvCorrect(view, body)
    }
  }

  it("appends disjoint tuples but retracts a previously unmatched composite lookup") {
    val setting = "spark.sql.shuffle.partitions"
    val initial = spark.conf.get(setting)
    spark.conf.set(setting, "2")
    try {
      val view = "sjo_tuples"
      sql("CREATE TABLE sjo_snap_events (id STRING, ts TIMESTAMP, site INT) USING DELTA")
      sql("INSERT INTO sjo_snap_events VALUES ('a','2024-01-01',2),('b','2024-01-02',3)")
      sql("CREATE TABLE sjo_snap_phones (id STRING, ts TIMESTAMP, phone STRING) USING DELTA")
      sql("CREATE TABLE sjo_snap_names (id STRING, ts TIMESTAMP, name STRING) USING DELTA")
      val body = """SELECT e.id, e.ts AS stamp, e.site, p.phone, n.name
                   |FROM sjo_snap_events e
                   |LEFT JOIN sjo_snap_phones p ON e.id=p.id AND e.ts=p.ts
                   |LEFT JOIN sjo_snap_names n ON n.ts=e.ts AND n.id=e.id""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
      def check(append: Boolean, deleted: Long): Unit = {
        val before = mvDataVersion(view)
        val row    = guarded(view)
        row.getAs[String]("reason") shouldBe "left_join_affected_keys"
        val steps = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == row.getAs[String]("refresh_id"))
        steps.exists(_.stepName == "slice_append") shouldBe append
        val changes = changesAfter(view, before)
        changes.where("_change_type='delete'").count() shouldBe deleted
        changes.where("id='b' AND stamp=TIMESTAMP '2024-01-02'").count() shouldBe 0L
        assertMvCorrect(view, body)
      }
      // Each component is present, but neither complete tuple exists.
      sql("INSERT INTO sjo_snap_events VALUES ('a','2024-01-02',8),('b','2024-01-01',4)")
      sql("INSERT INTO sjo_snap_names VALUES ('a','2024-01-02','first'),('a','2024-01-02','second')")
      check(append = true, deleted = 0L)
      // Only inserts on the source can still replace the old null-extended row.
      sql("INSERT INTO sjo_snap_phones VALUES ('a','2024-01-01','new')")
      check(append = false, deleted = 1L)
    } finally spark.conf.set(setting, initial)
  }

  it("uses the composite key while a parent lookup can still affect multiple snapshots") {
    val view = "sjo_parent_resolution"
    sql("CREATE TABLE sjo_reports (id STRING, ts INT, parent INT) USING DELTA")
    sql("INSERT INTO sjo_reports VALUES ('a',1,7),('a',1,8),('a',2,7),('b',1,9)")
    sql("CREATE TABLE sjo_parents (id INT, label STRING) USING DELTA")
    sql("INSERT INTO sjo_parents VALUES (7,'old'),(7,'old'),(8,'other')")
    sql("CREATE TABLE sjo_skus (id STRING, ts INT, sku STRING) USING DELTA")
    val body = """SELECT r.id,r.ts,r.parent,p.label,s.sku
                 |FROM sjo_reports r
                 |LEFT JOIN (SELECT DISTINCT id,label FROM sjo_parents) p ON p.id=r.parent
                 |LEFT JOIN sjo_skus s ON r.id=s.id AND s.ts=r.ts""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    def check(): Unit = {
      val start = mvDataVersion(view)
      val row   = guarded(view)
      row.getAs[String]("reason") shouldBe "left_join_affected_keys"
      val steps = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == row.getAs[String]("refresh_id"))
      steps.exists(_.stepName == "generate_refresh_sql.compile") shouldBe false
      changesAfter(view, start).where("id='b'").count() shouldBe 0L
      assertMvCorrect(view, body)
    }
    sql("INSERT INTO sjo_skus VALUES ('a',1,'small')")
    sql("INSERT INTO sjo_parents VALUES (7,'new')")
    check()
    sql("UPDATE sjo_parents SET id=8 WHERE id=7 AND label='old'")
    sql("DELETE FROM sjo_skus WHERE ts=1")
    check()
  }

  it("retracts and restores null-extended copies on a qualified composite lookup without rewriting siblings") {
    val view = "sjo_enriched"
    sql("CREATE TABLE sjo_facts (k STRING, t TIMESTAMP) USING DELTA")
    sql("INSERT INTO sjo_facts VALUES ('x','2024-01-01'),('x','2024-01-01'),('x','2024-01-02'),(NULL,'2024-01-01')")
    Seq("sjo_tags", "sjo_codes", "sjo_labels").foreach { table =>
      sql(s"CREATE TABLE $table (k STRING, t TIMESTAMP, v STRING) USING DELTA")
      sql(s"INSERT INTO $table VALUES ('x','2024-01-02','same'),(NULL,'2024-01-01','none')")
    }
    sql("INSERT INTO sjo_tags VALUES ('x','2024-01-01','a')")
    sql("INSERT INTO sjo_codes VALUES ('x','2024-01-01','b')")
    val body = """SELECT f.k, f.t, a.v AS tag, b.v AS code, c.v AS label
                 |FROM sjo_facts f
                 |LEFT JOIN sjo_tags a ON f.k=a.k AND f.t=a.t
                 |LEFT JOIN sjo_codes b ON f.k=b.k AND f.t=b.t
                 |LEFT JOIN `spark_catalog`.`default`.sjo_labels c ON f.k=c.k AND f.t=c.t""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    metadata(view).refreshType shouldBe RefreshTypeCode.SimpleProjection
    assertMvCorrect(view, body)

    def check(withdrawn: Int, selected: Int): Unit = {
      val before = mvDataVersion(view)
      val row    = guarded(view)
      row.getAs[String]("outcome") shouldBe "incremental_executed"
      row.getAs[String]("reason") shouldBe "left_join_affected_keys"
      assertMvCorrect(view, body)
      val scope = RefreshProfileCatalog
        .scanAll(spark)
        .find(s => s.refreshId == row.getAs[String]("refresh_id") && s.stepName == "left_join_execution_scope")
        .get
      scope.detail should endWith(s";selected_rows=$selected")
      mvDataVersion(view) shouldBe before + 1
      val changes = changesAfter(view, before)
      changes.where("k IS NULL OR t <> TIMESTAMP '2024-01-01'").count() shouldBe 0L
      changes.where("_change_type='delete'").count() shouldBe withdrawn.toLong
      changes.where("_change_type='insert'").count() shouldBe selected.toLong
    }

    sql("INSERT INTO sjo_labels VALUES ('x','2024-01-01','late')")
    // The label domain depends only on the fact tuple, not the fan-out of tags and codes.
    val ownerJoins = scala.collection.mutable.ArrayBuffer.empty[Int]
    val listener = new QueryExecutionListener {
      override def onSuccess(name: String, qe: QueryExecution, durationNs: Long): Unit =
        if (
          name == "left_join_domain" && qe.analyzed.exists {
            case _: Distinct | _: Deduplicate => true
            case _                            => false
          }
        )
          ownerJoins += qe.analyzed.collect { case j: Join if j.joinType == LeftOuter => j }.size
      override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()
    }
    OpenIvmCostCountBus.drain(spark.sparkContext)
    spark.listenerManager.register(listener)
    try {
      check(2, 2)
      OpenIvmCostCountBus.drain(spark.sparkContext)
      ownerJoins.toList shouldBe List(0)
    } finally spark.listenerManager.unregister(listener)
    sql("INSERT INTO sjo_labels VALUES ('x','2024-01-01','late'),(NULL,'2024-01-01','ignored')")
    check(2, 4)
    sql("DELETE FROM sjo_labels WHERE v='late'")
    check(4, 2)

    // A match with a NULL payload leaves the result bag unchanged but consumes the cut.
    val version = mvDataVersion(view)
    sql("INSERT INTO sjo_labels VALUES ('x','2024-01-01',NULL)")
    guarded(view).getAs[String]("outcome") shouldBe "incremental_executed"
    guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
    mvDataVersion(view) shouldBe version
    assertMvCorrect(view, body)

    sql("UPDATE sjo_facts SET k='y' WHERE k='x' AND t=TIMESTAMP '2024-01-01'")
    sql("UPDATE sjo_labels SET k='y',v='moved' WHERE v IS NULL")
    check(2, 2)

    val prior = mvDataVersion(view)
    sql("INSERT INTO sjo_facts VALUES ('x','2024-01-02')")
    guarded(view).getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(view, body)
    changesAfter(view, prior).select("_change_type").collect().toSeq.map(_.getString(0)) shouldBe Seq("insert")
  }

  it("finds changed owners through a shared registry without replaying unrelated fact timestamps") {
    val view = "sjo_registry"
    sql("CREATE TABLE sjo_events (ts INT, id INT) USING DELTA")
    sql("CREATE TABLE sjo_registry_rows (id INT, path STRING, live BOOLEAN) USING DELTA")
    sql("CREATE TABLE sjo_offers (path STRING, code INT) USING DELTA")
    sql("CREATE TABLE sjo_terms (code INT, label INT) USING DELTA")
    sql("INSERT INTO sjo_events VALUES (10,1),(11,1),(12,2),(13,3),(14,4),(15,5),(16,6),(17,1)")
    sql("INSERT INTO sjo_registry_rows VALUES (1,'a',true),(2,'b',true),(3,'c',true),(4,'d',true),(5,'e',true)")
    sql("INSERT INTO sjo_offers VALUES ('c',50), ('d',NULL)")
    sql("INSERT INTO sjo_terms VALUES (0,10),(50,20)")
    val body = """WITH enriched AS (
                 |  SELECT f.ts, r.path AS owner, o.code FROM sjo_events f
                 |  JOIN (SELECT id, path FROM sjo_registry_rows WHERE live) r ON f.id = r.id
                 |  LEFT JOIN sjo_offers o ON r.path = o.path
                 |)
                 |SELECT e.ts, e.owner, t.label FROM enriched e
                 |LEFT JOIN sjo_terms t ON COALESCE(e.code, 0) = t.code""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    val before = mvDataVersion(view)

    sql("DELETE FROM sjo_events WHERE ts = 10")
    sql("INSERT INTO sjo_events VALUES (18,1)")
    sql("UPDATE sjo_registry_rows SET path = 'new' WHERE id = 2")
    sql("INSERT INTO sjo_registry_rows VALUES (6,'f',true)")
    sql("UPDATE sjo_offers SET code = IF(path = 'd', 50, NULL)")
    sql("UPDATE sjo_terms SET label = label WHERE code = 0")

    val row = guarded(view)
    row.getAs[String]("reason") shouldBe "left_join_affected_keys"
    val scope = RefreshProfileCatalog
      .scanAll(spark)
      .find(s => s.refreshId == row.getAs[String]("refresh_id") && s.stepName == "left_join_execution_scope")
      .get
    scope.detail should endWith(";changed_keys=7;selected_rows=5")
    changesAfter(view, before).where("ts IN (11, 15, 17)").count() shouldBe 0L
    assertMvCorrect(view, body)
    guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
  }

  it("reads a constant-projected lookup by its constant key, even when the last lookup has no owner") {
    val view = "sjo_constant"
    sql("CREATE TABLE sjo_constant_facts (id INT) USING DELTA")
    sql("CREATE TABLE sjo_constant_codes (v INT) USING DELTA")
    sql("CREATE TABLE sjo_constant_labels (id INT, label INT) USING DELTA")
    sql("INSERT INTO sjo_constant_facts VALUES (1),(2)")
    sql("INSERT INTO sjo_constant_codes VALUES (3)")
    val body = """SELECT f.id, a.v, b.label FROM sjo_constant_facts f
                 |LEFT JOIN (SELECT 1 AS k, v FROM sjo_constant_codes) a ON f.id=a.k
                 |LEFT JOIN sjo_constant_labels b ON f.id=b.id""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    // Every lookup row holds the key 1, so a domain selects all of them or none.
    Seq(
      "INSERT INTO sjo_constant_labels VALUES (7,3)",
      "INSERT INTO sjo_constant_codes VALUES (4)",
      "INSERT INTO sjo_constant_labels VALUES (1,5)",
      "DELETE FROM sjo_constant_codes WHERE v = 3"
    ).foreach { change =>
      sql(change)
      withClue(s"after $change: ") {
        guarded(view).getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(view, body)
      }
    }
  }

  it("finds owners through both missing and null-valued assignments without selecting unrelated keys") {
    val view = "sjo_assignees"
    sql("CREATE TABLE sjo_issues (id INT, author STRING) USING DELTA")
    sql("CREATE TABLE sjo_assignments (id INT, assignee STRING) USING DELTA")
    sql("CREATE TABLE sjo_people (alias STRING, label STRING) USING DELTA")
    sql("INSERT INTO sjo_issues VALUES (1,'a'),(1,'a'),(2,NULL),(3,NULL),(NULL,NULL)")
    sql("INSERT INTO sjo_assignments VALUES (2,NULL),(3,'other'),(NULL,'other')")
    sql("INSERT INTO sjo_people VALUES ('a','Author'),('other','Stable')")
    val body = """SELECT i.id, p.label AS author, q.label AS assignee
                 |FROM sjo_issues i LEFT JOIN sjo_assignments a ON i.id <=> a.id
                 |LEFT JOIN sjo_people p ON LOWER(TRIM(i.author)) = p.alias
                 |LEFT JOIN sjo_people q ON LOWER(TRIM(COALESCE(a.assignee, 'missing'))) = q.alias""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")

    def check(selected: Int): Unit = {
      val before = mvDataVersion(view)
      val row    = guarded(view)
      row.getAs[String]("outcome") shouldBe "incremental_executed"
      row.getAs[String]("reason") shouldBe "left_join_affected_keys"
      val scope = RefreshProfileCatalog
        .scanAll(spark)
        .find(s => s.refreshId == row.getAs[String]("refresh_id") && s.stepName == "left_join_execution_scope")
        .get
      scope.detail should endWith(s";changed_keys=2;selected_rows=$selected")
      mvDataVersion(view) shouldBe before + 1
      changesAfter(view, before).where("id IS NULL OR id = 3").count() shouldBe 0L
      assertMvCorrect(view, body)
      guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
    }

    sql("INSERT INTO sjo_people VALUES ('missing','Default'),('missing','Default')")
    check(6)
    sql("DELETE FROM sjo_people WHERE alias = 'missing'")
    check(3)
  }

  it("follows both images of an alias move through the assignee, author and missing fallbacks") {
    val view = "sjo_mix_roles"
    sql("CREATE TABLE sjo_mix_tickets (id INT, author STRING) USING DELTA")
    sql("CREATE TABLE sjo_mix_links (id INT, assignee STRING) USING DELTA")
    sql("CREATE TABLE sjo_mix_aliases (alias STRING, label STRING) USING DELTA")
    sql("INSERT INTO sjo_mix_tickets VALUES (1,' Ann '),(1,' Ann '),(2,'Ann'),(3,'Ann'),(4,NULL),(5,NULL)")
    sql("INSERT INTO sjo_mix_links VALUES (2,NULL),(3,'other'),(5,' ANN ')")
    sql("INSERT INTO sjo_mix_aliases VALUES ('ann','Old'),('ann','Old'),('other','Stable')")
    val body = """SELECT i.id, q.label AS assignee
                 |FROM sjo_mix_tickets i LEFT JOIN sjo_mix_links a ON i.id <=> a.id
                 |LEFT JOIN sjo_mix_aliases q
                 |  ON LOWER(TRIM(COALESCE(a.assignee, i.author, 'missing'))) = q.alias""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    sql(s"CREATE MATERIALIZED VIEW sjo_mix_copy $strict AS SELECT id, assignee FROM $view")
    val before = mvDataVersion(view)
    sql("UPDATE sjo_mix_aliases SET alias='missing', label='New' WHERE alias='ann'")
    guarded(view).getAs[String]("reason") shouldBe "left_join_affected_keys"
    guarded("sjo_mix_copy").getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(view, body)
    assertMvCorrect("sjo_mix_copy", body)
    val changes = changesAfter(view, before)
    changes.where("id = 3").count() shouldBe 0L
    changes.where("_change_type = 'delete'").count() shouldBe 9L
    changes.where("_change_type = 'insert'").count() shouldBe 6L
    guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
    mvDataVersion(view) shouldBe before + 1
  }

  it("matches a null-safe lookup through a chain of optional joins without dropping a residual predicate") {
    val view = "sjo_chain_owners"
    sql("CREATE TABLE sjo_chain_roots (id INT) USING DELTA")
    sql("CREATE TABLE sjo_chain_edges (id INT, dest INT, rev INT) USING DELTA")
    sql("CREATE TABLE sjo_chain_labels (id INT, label STRING) USING DELTA")
    sql("INSERT INTO sjo_chain_roots VALUES (1),(1),(2),(3),(4),(5),(NULL)")
    sql("""INSERT INTO sjo_chain_edges VALUES
          |(2,20,2),(3,30,1),(4,40,1),(5,50,1),(NULL,30,1),
          |(20,200,1),(30,300,2),(40,400,2),(50,500,2),
          |(200,7,0),(300,7,0),(400,NULL,0),(500,8,0)""".stripMargin)
    sql("INSERT INTO sjo_chain_labels VALUES (7,'Stable')")
    val body = """SELECT i.id, q.label FROM sjo_chain_roots i
                 |LEFT JOIN sjo_chain_edges a ON i.id <=> a.id
                 |LEFT JOIN sjo_chain_edges b ON a.dest = b.id AND a.rev < b.rev
                 |LEFT JOIN sjo_chain_edges c ON b.dest = c.id
                 |LEFT JOIN sjo_chain_labels q ON c.dest <=> q.id""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    sql(s"CREATE MATERIALIZED VIEW sjo_chain_copy $strict AS SELECT id, label FROM $view")

    def check(deleted: Long, inserted: Long): Unit = {
      val before = mvDataVersion(view)
      guarded(view).getAs[String]("reason") shouldBe "left_join_affected_keys"
      guarded("sjo_chain_copy").getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect(view, body)
      assertMvCorrect("sjo_chain_copy", body)
      val changes = changesAfter(view, before)
      changes.where("id IS NULL OR id IN (3,5)").count() shouldBe 0L
      changes.where("_change_type = 'delete'").count() shouldBe deleted
      changes.where("_change_type = 'insert'").count() shouldBe inserted
      guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
      guarded("sjo_chain_copy").getAs[String]("outcome") shouldBe "no_pending_deltas"
      mvDataVersion(view) shouldBe before + 1
    }

    sql("INSERT INTO sjo_chain_labels VALUES (NULL,'Default'),(NULL,'Default')")
    check(4, 8)
    sql("DELETE FROM sjo_chain_labels WHERE id IS NULL")
    check(8, 4)
  }

  it("carries a null-safe owner key into a filtered lookup with inner and optional joins") {
    val view = "sjo_bucket_items"
    sql("CREATE TABLE sjo_buckets (code STRING) USING DELTA")
    sql("CREATE TABLE sjo_links (id INT, ref INT) USING DELTA")
    sql("CREATE TABLE sjo_access (id INT, active BOOLEAN) USING DELTA")
    sql("CREATE TABLE sjo_codes_by_ref (ref INT, tag STRING) USING DELTA")
    sql("INSERT INTO sjo_buckets VALUES (NULL),(NULL),('next'),('stable')")
    sql("INSERT INTO sjo_links VALUES (1,10),(2,20),(3,30),(4,10),(5,10)")
    sql("INSERT INTO sjo_access VALUES (1,true),(2,true),(3,true),(4,false)")
    sql("INSERT INTO sjo_codes_by_ref VALUES (20,'next'),(30,'stable')")
    val body = """SELECT b.code, r.item FROM sjo_buckets b LEFT JOIN (
                 |  SELECT l.id AS item, t.tag AS code FROM sjo_links l
                 |  INNER JOIN sjo_access a ON l.id = a.id
                 |  LEFT JOIN sjo_codes_by_ref t ON l.ref = t.ref
                 |  WHERE a.active OR t.tag IS NULL
                 |) r ON b.code <=> r.code""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    val before = mvDataVersion(view)
    sql("INSERT INTO sjo_codes_by_ref VALUES (10,'next'),(10,'next')")
    guarded(view).getAs[String]("reason") shouldBe "left_join_affected_keys"
    assertMvCorrect(view, body)
    changesAfter(view, before).where("code = 'stable'").count() shouldBe 0L
  }

  it("refuses an ahead lookup cursor and a feed gap even when strict overwrite repair is enabled") {
    val view = "sjo_guard"
    sql("CREATE TABLE sjo_left (id INT) USING DELTA")
    sql("CREATE TABLE sjo_right (id INT, v STRING) USING DELTA")
    sql("INSERT INTO sjo_left VALUES (1),(2)")
    val body = "SELECT f.id, r.v FROM sjo_left f LEFT JOIN `default`.`sjo_right` r ON f.id=r.id"
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    def meta  = metadata(view)
    def state = (mvDataVersion(view), meta.changeWatermarks, CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables))
    val source = meta.sourceTables.find(_.endsWith(".sjo_right")).get
    spark.conf.set(FeatureGate.StrictRepairEnabledKey, "true")
    try {
      sql("INSERT INTO sjo_right VALUES (1,'first')")
      CdfWatermarkCatalog.put(spark, view, source, DeltaTableVersion.requireLatest(spark, source))
      val ahead = state
      intercept[IllegalStateException](guarded(view)).getMessage should include("watermark")
      state shouldBe ahead
      CdfWatermarkCatalog.removeSources(spark, view, Seq(source))
      guarded(view).getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect(view, body)

      sql("ALTER TABLE sjo_right SET TBLPROPERTIES ('delta.enableChangeDataFeed'='false')")
      sql("UPDATE sjo_right SET v='unseen'")
      sql("ALTER TABLE sjo_right SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      val gap = state
      intercept[IllegalStateException](guarded(view)).getMessage should include("INCREMENTAL STRICT")
      state shouldBe gap
    } finally spark.conf.unset(FeatureGate.StrictRepairEnabledKey)
  }

  private def autoLookup(view: String, writeZone: String): String = {
    sql(s"CREATE TABLE ${view}_items (id INT, stamp TIMESTAMP) USING DELTA")
    sql(s"CREATE TABLE ${view}_tags (id INT, tag STRING) USING DELTA")
    sql(s"""INSERT INTO ${view}_items VALUES
           |(1,TIMESTAMP '2026-01-01 12:00:00Z'),(2,TIMESTAMP '2026-01-03 00:30:00Z')""".stripMargin)
    sql(s"INSERT INTO ${view}_tags VALUES (1,'unchanged')")
    val body = s"""SELECT f.id, CAST(f.stamp AS DATE) AS d, r.tag FROM ${view}_items f
                  |LEFT JOIN `default`.`${view}_tags` r ON f.id=r.id""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view $props AS $body")
    val initial = metadata(view)
    initial.refreshType shouldBe RefreshTypeCode.SimpleProjection
    initial.refreshPolicy shouldBe RefreshPolicy.Auto
    initial.properties should contain key (WindowPartitionKeys.SettingsKey)
    sql(s"INSERT INTO ${view}_tags VALUES (2,'late')")
    // A write under another zone rebuilds rather than merging rows from both zones.
    val rebuilt = spark.conf.get(zone) != writeZone
    MvCommandHelper.withSessionConf(spark, Map(zone -> writeZone)) {
      val receipt = guarded(view)
      if (rebuilt)
        (receipt.getAs[String]("outcome"), receipt.getAs[String]("reason")) shouldBe
          (("full_refresh_executed", "sql_settings_changed"))
      else receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect(view, body)
    }
    body
  }

  Seq(false, true).foreach { optIn =>
    it(s"rejects a promoted outer projection after an incompatible AUTO lookup write (key probe: $optIn)") {
      restartSpark(extraSparkConf + (LeftJoinAffectedKeys.EnabledKey -> optIn.toString))
      MvCommandHelper.withSessionConf(spark, Map(zone -> "UTC")) {
        val view = s"sjo_mixed_$optIn"
        autoLookup(view, "America/Los_Angeles")
        val written = metadata(view)
        written.properties should contain key (WindowPartitionKeys.SettingsKey)
        sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT")
        sql(s"DELETE FROM ${view}_tags WHERE id=${if (optIn) 1 else 2}")
        def cut = (
          mvDataVersion(view),
          metadata(view).changeWatermarks,
          CdfWatermarkCatalog.getAll(spark, view, written.sourceTables)
        )
        val before = cut
        intercept[WindowPartitionKeys.Unproven](guarded(view)).getMessage should include(
          "spark.sql.session.timeZone"
        )
        cut shouldBe before
      }
    }
  }

  it("records skipped outer lookup cuts without invalidating a compatible AUTO baseline before promotion") {
    restartSpark(
      extraSparkConf ++ Map(
        FeatureGate.NoopFastExitEnabledKey          -> "true",
        FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true"
      )
    )
    MvCommandHelper.withSessionConf(spark, Map(zone -> "UTC")) {
      val view    = "sjo_kept"
      val body    = autoLookup(view, "UTC")
      val written = metadata(view)
      val source  = written.sourceTables.find(_.endsWith(s".${view}_tags")).get
      def aligned(): Unit = {
        val end = DeltaTableVersion.requireLatest(spark, source)
        metadata(view).changeWatermarks(source) shouldBe ChangeWatermark.DeltaVersion(end)
        CdfWatermarkCatalog.get(spark, view, source) shouldBe Some(end)
      }
      guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
      sql(s"INSERT INTO ${view}_tags VALUES (3,'transient')")
      sql(s"DELETE FROM ${view}_tags WHERE id=3")
      guarded(view).getAs[String]("outcome") shouldBe "cdf_net_zero_skip"
      aligned()
      sql(s"ALTER TABLE ${view}_tags SET TBLPROPERTIES ('sjo.marker'='unchanged')")
      guarded(view).getAs[String]("outcome") shouldBe "noop_fast_exit"
      aligned()
      sql(s"CREATE OR REPLACE MATERIALIZED VIEW $view $strict AS $body")
      mvDataVersion(view) shouldBe written.lastVersion
      MvCommandHelper.withSessionConf(spark, Map(zone -> "America/Los_Angeles")) {
        intercept[WindowPartitionKeys.Unproven](guarded(view)).getMessage should include(zone)
      }
      mvDataVersion(view) shouldBe written.lastVersion
      aligned()
      sql(s"DELETE FROM ${view}_tags WHERE id=2")
      val receipt = guarded(view)
      receipt.getAs[String]("reason") shouldBe "left_join_affected_keys"
      assertMvCorrect(view, body)
    }
  }
}
