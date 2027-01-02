package org.openivm.spark.commands

import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.openivm.ParquetScanMetrics
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class UnionRepairKeysCdfSpec extends IvmParitySpecBase("union-repair-keys") with CdfMode {
  override protected def compiledProgramOnly: Boolean = true

  // These cases name keyed strategies, which only the slice writer records. Without Delta's metadata row index the
  // located writer, which would write the same keys under its own step, is not eligible.
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                                -> "true",
    AppendOnlyProjection.EnabledKey                              -> "true",
    "spark.openivm.refresh.groupProjectionAffectedKeys.enabled"  -> "true",
    "spark.databricks.delta.deletionVectors.useMetadataRowIndex" -> "false"
  )
  private def changesSince(view: String, version: Long) =
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation(view))

  it("replaces signed UNION ALL hash buckets including duplicates and unchanged siblings") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    for (name <- List("first", "second")) {
      sql(s"CREATE TABLE ${name}_raw(id INT, a STRING, payload INT) USING DELTA")
      sql(s"INSERT INTO ${name}_raw VALUES (1,'A',1),(2,'a',1),(3,NULL,2),(4,'x',9)")
      sql(s"CREATE MATERIALIZED VIEW ${name}_mv $policy AS SELECT * FROM ${name}_raw")
    }
    val q = """WITH u AS (
      | SELECT a, payload FROM first_mv WHERE payload > 0
      | UNION ALL SELECT a, payload FROM second_mv
      |)
      | SELECT md5(lower(a)) AS bucket, payload FROM u""".stripMargin
    val rollup = "SELECT bucket, count(*) AS n FROM bucket_mv GROUP BY bucket"
    sql(s"CREATE MATERIALIZED VIEW bucket_mv $policy AS $q")
    sql(s"CREATE MATERIALIZED VIEW bucket_counts $policy AS $rollup")
    def check(): Unit = {
      Seq("first_mv", "second_mv", "bucket_mv", "bucket_counts").foreach(refreshMv)
      assertMvCorrect("bucket_mv", q)
      assertMvCorrect("bucket_counts", rollup)
    }
    sql("DELETE FROM first_raw WHERE id IN (1,3)")
    check()
    sql("UPDATE second_raw SET a='b' WHERE id=2")
    sql("UPDATE first_raw SET payload=0 WHERE id=2")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("bucket_mv") && r.stepName == "union_projection_keys") shouldBe 2
  }

  it("repairs repeated UNION ALL branches by unchanged input fields, including null keys") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE metric_inputs(id STRING, n INT) USING DELTA")
    sql("INSERT INTO metric_inputs VALUES ('a',2),('b',1),(NULL,1),(NULL,2)")
    sql(s"CREATE MATERIALIZED VIEW metrics $policy AS SELECT * FROM metric_inputs")
    val q = """WITH u AS (
      | SELECT id, n + 1 AS value, 'start' AS stage FROM metrics WHERE n>0
      | UNION ALL SELECT id, n - 1 AS value, 'end' AS stage FROM metrics WHERE n>1
      | UNION ALL SELECT id, n + 1 AS value, 'start' AS stage FROM metrics WHERE n>1 OR id IS NULL
      |)
      | SELECT id,value,stage FROM u WHERE value >= 1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW slices_mv $policy AS $q")
    def check(): Unit = {
      refreshMv("metrics")
      refreshMv("slices_mv")
      assertMvCorrect("slices_mv", q)
    }
    sql("UPDATE metric_inputs SET id='b',n=1 WHERE id='a'")
    check()
    sql("DELETE FROM metric_inputs WHERE id IS NULL AND n=2")
    check()
    val profile = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("slices_mv"))
    profile.count(_.stepName == "union_projection_keys") shouldBe 2
    profile.count(_.stepName == "union_projection_single_scan") shouldBe 2
  }

  it("repairs wide UNION ALL changes by the parent groups and preserves untouched owners") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    // The full (owner, id) key exceeds the driver predicate budget. Include a NULL
    // group, overlapping arms and an unchanged owner outside the replaced slice.
    sql("""CREATE TABLE trail USING DELTA AS
          |SELECT IF(id=0, 2, CAST(id%2 AS INT)) AS owner, id FROM range(140000)""".stripMargin)
    sql(s"""CREATE MATERIALIZED VIEW positions_by_owner $policy AS
           |SELECT owner, id, ROW_NUMBER() OVER (PARTITION BY owner ORDER BY id) AS pos FROM trail""".stripMargin)
    val q = """WITH u AS (
              | SELECT owner,id,pos+1 AS n FROM positions_by_owner WHERE pos<=2
              | UNION ALL SELECT owner,id,pos+1 AS n FROM positions_by_owner WHERE pos=1
              | UNION ALL SELECT owner,id,pos-1 AS n FROM positions_by_owner WHERE pos=2
              |)
              |SELECT owner,id,n FROM u WHERE n>0""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW top_positions $policy AS $q")
    val version = mvDataVersion("top_positions")
    // The first write is a hint. The second commit changes a different owner.
    sql("UPDATE trail SET owner=NULL WHERE id=1")
    refreshMv("positions_by_owner")
    sql("UPDATE trail SET owner=NULL WHERE id=2")
    refreshMv("positions_by_owner")
    refreshMv("top_positions")
    assertMvCorrect("top_positions", q)
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("top_positions") && r.stepName == "union_projection_parent_groups") shouldBe 1
    changesSince("top_positions", version).where("owner=2").count() shouldBe 0L
  }

  it("keeps a UNION ALL alias from choosing an unrelated parent group") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE alias_source(owner INT, id INT) USING DELTA")
    sql("INSERT INTO alias_source VALUES (1, 10), (2, 20)")
    sql(
      s"""CREATE MATERIALIZED VIEW alias_parent $policy AS
           |SELECT owner, id, ROW_NUMBER() OVER (PARTITION BY owner ORDER BY id) AS pos FROM alias_source""".stripMargin
    )
    val arms = (1 to 3)
      .map { i =>
        s"SELECT owner AS account, pos AS owner, id FROM alias_parent WHERE pos <= $i"
      }
      .mkString(" UNION ALL ")
    val q = s"WITH u AS ($arms) SELECT account, owner, id FROM u WHERE id>=0"
    sql(s"CREATE MATERIALIZED VIEW alias_child $policy AS $q")
    val version = mvDataVersion("alias_child")
    sql("UPDATE alias_source SET id=11 WHERE owner=1")
    refreshMv("alias_parent")
    refreshMv("alias_child")
    assertMvCorrect("alias_child", q)
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("alias_child") && r.stepName == "union_projection_single_scan") shouldBe 1
    changesSince("alias_child", version).where("account=2").count() shouldBe 0L
  }

  it("limits a grouped fact to its keys only when a ranked lookup preserves every winning payload") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE meter_deliveries(id STRING, meter STRING, units INT) USING DELTA")
    sql("CREATE TABLE catalog_history(meter STRING, ts INT, label STRING) USING DELTA")
    sql("INSERT INTO meter_deliveries VALUES ('old','m',1), ('spot','x',1), ('unknown','z',1)")
    sql("INSERT INTO catalog_history VALUES ('m',1,'a'), ('m',2,'a'), ('x',1,NULL)")
    sql(s"CREATE MATERIALIZED VIEW catalog_feed $policy AS SELECT * FROM catalog_history")
    val q = """WITH g AS (SELECT id, MIN(meter) AS meter, SUM(units) AS units FROM meter_deliveries GROUP BY id),
      | ranked AS (SELECT meter,label,ROW_NUMBER() OVER (PARTITION BY meter ORDER BY ts DESC,label) AS rn
      |   FROM catalog_feed),
      | lookup AS (SELECT meter,label FROM ranked WHERE rn=1)
      | SELECT CAST(g.id AS STRING) AS id,g.units,lookup.label FROM g LEFT JOIN lookup ON g.meter=lookup.meter""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW charges $policy AS $q")
    val counts = "SELECT label, COUNT(*) n FROM charges GROUP BY label"
    sql(s"CREATE MATERIALIZED VIEW label_counts $policy AS $counts")
    def check(expected: Int): Unit = {
      sql("UPDATE meter_deliveries SET units=units+1 WHERE id='spot'")
      refreshMv("catalog_feed")
      refreshMv("charges")
      refreshMv("label_counts")
      assertMvCorrect("charges", q)
      assertMvCorrect("label_counts", counts)
      RefreshProfileCatalog
        .scanAll(spark)
        .count(r => r.viewName.endsWith("charges") && r.stepName == "joined_window_keys") shouldBe expected
    }
    sql("UPDATE catalog_history SET ts=3 WHERE ts=1")
    check(1)
    // A lower ranked row can become the winner without its own row changing.
    sql("UPDATE catalog_history SET label='b' WHERE ts=2")
    check(1)
    sql("UPDATE catalog_history SET ts=0 WHERE meter='m' AND ts=3")
    check(1)
    sql("INSERT INTO catalog_history VALUES ('z', 1, 'new')")
    check(1)
  }

  it("repairs a grouped fact by day while its lookup is unchanged and keeps lookup changes on the native path") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE usage_rows(id INT, meter STRING, ts TIMESTAMP, qty DOUBLE, note STRING) USING DELTA")
    sql("CREATE TABLE meters(id STRING) USING DELTA")
    sql("INSERT INTO meters VALUES ('a'), ('A'), (NULL)")
    sql("""INSERT INTO usage_rows VALUES
        | (1, 'a', TIMESTAMP '2024-01-01 01:00:00', 1.0, 'old'),
        | (2, 'b', TIMESTAMP '2024-01-02 01:00:00', 2.0, 'keep'),
        | (3, 'a', TIMESTAMP '2024-01-01 02:00:00', 2.0, 'new')""".stripMargin)
    sql(s"CREATE MATERIALIZED VIEW meter_ref $policy AS SELECT id FROM meters")
    val q = """WITH look AS (SELECT DISTINCT lower(id) AS k FROM meter_ref),
        | classified AS (
        |   SELECT cast(f.ts AS DATE) AS day_id, f.meter, d.k IS NOT NULL AS known, f.qty, f.ts, f.note
        |   FROM usage_rows f LEFT JOIN look d ON f.meter=d.k),
        | totals AS (
        |   SELECT day_id,meter,known,COUNT(*) AS n,SUM(qty) AS total,MIN(ts) AS start_ts,
        |          MIN(IF(known,note,NULL)) AS example
        |   FROM classified GROUP BY day_id,meter,known)
        | SELECT day_id, meter,known,n,total,start_ts,example,cast(day_id AS TIMESTAMP) AS event_time FROM totals""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW daily_usage $policy AS $q")
    def check(): Unit = {
      refreshMv("meter_ref")
      refreshMv("daily_usage")
      assertMvCorrect("daily_usage", q)
    }
    sql("UPDATE usage_rows SET ts=TIMESTAMP '2024-01-02 03:00:00',meter='b' WHERE id=1")
    check()
    sql("INSERT INTO usage_rows VALUES (4, NULL, NULL, NULL, 'missing')")
    sql("DELETE FROM usage_rows WHERE id=3")
    check()
    sql("INSERT INTO meters VALUES ('b')")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("daily_usage") && r.stepName == "joined_aggregate_keys") shouldBe 2
  }

  it("repairs joined groups from either side of an inner equality and maintains hidden counts") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE findings(machine STRING, ts INT, tag STRING) USING DELTA")
    sql("CREATE TABLE audits(machine STRING, ts INT, region STRING) USING DELTA")
    sql("INSERT INTO findings VALUES ('a',1,'x'),('a',1,'X'),('b',2,'y'),('b',3,'z')")
    sql("INSERT INTO audits VALUES ('a',1,'east'),('b',2,'west')")
    sql(s"CREATE MATERIALIZED VIEW finding_feed $policy AS SELECT DISTINCT machine,ts,tag FROM findings")
    sql(s"CREATE MATERIALIZED VIEW audit_feed $policy AS SELECT machine,ts,region FROM audits")
    val q = """SELECT a.machine,lower(f.tag) AS code,MAX(a.region) AS region,CAST(COUNT(*) AS INT) AS n
       |FROM finding_feed f INNER JOIN audit_feed a ON f.machine=a.machine AND f.ts=a.ts
       |GROUP BY a.machine,lower(f.tag)""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW summaries $policy AS $q")
    val downstream = "SELECT machine,n FROM summaries"
    sql(s"CREATE MATERIALIZED VIEW finding_counts $policy AS $downstream")
    def check(): Unit = {
      refreshMv("finding_feed")
      refreshMv("audit_feed")
      refreshMv("summaries")
      refreshMv("finding_counts")
      assertMvCorrect("summaries", q)
      assertMvCorrect("finding_counts", s"SELECT machine,n FROM ($q)")
    }
    sql("DELETE FROM findings WHERE tag='X'")
    check()
    sql("UPDATE audits SET ts=3 WHERE machine='b'")
    check()
    sql("DELETE FROM audits WHERE machine='a'")
    sql("INSERT INTO findings VALUES ('b',3,'Z')")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("summaries") && r.stepName == "joined_aggregate_keys") shouldBe 3
  }

  it("looks up the group when an inner join key differs from the output key") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE scores(id INT, v INT) USING DELTA")
    sql("CREATE TABLE owners(id INT, team STRING) USING DELTA")
    sql("INSERT INTO scores VALUES (1,10),(1,20),(2,30),(3,40)")
    sql("INSERT INTO owners VALUES (1,'a'),(2,'a'),(3,'b')")
    sql(s"CREATE MATERIALIZED VIEW score_feed $policy AS SELECT id,v FROM scores")
    sql(s"CREATE MATERIALIZED VIEW owner_feed $policy AS SELECT id,team FROM owners")
    val q = """SELECT o.team,MAX(s.v) AS peak,CAST(COUNT(*) AS INT) AS n
       |FROM score_feed s INNER JOIN owner_feed o ON s.id=o.id GROUP BY o.team""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW team_scores $policy AS $q")
    def check(): Unit = {
      refreshMv("score_feed")
      refreshMv("owner_feed")
      refreshMv("team_scores")
      assertMvCorrect("team_scores", q)
    }
    sql("DELETE FROM scores WHERE id=2")
    check()
    sql("UPDATE owners SET team='c' WHERE id=1")
    sql("DELETE FROM scores WHERE id=1 AND v=10")
    check()
    sql("DELETE FROM owners WHERE id=3")
    sql("DELETE FROM scores WHERE id=3")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("team_scores") && r.stepName == "joined_aggregate_keys") shouldBe 3
  }

  it("replaces nested UNION rank winners after a key move and a wide mixed change") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE recent_events(k STRING, ts INT, v STRING) USING DELTA")
    sql("CREATE TABLE archive_events(k STRING, ts INT, v STRING) USING DELTA")
    sql("INSERT INTO recent_events VALUES ('a',2,'first'),('a',4,'second'),(NULL,2,'unknown')")
    sql("INSERT INTO archive_events VALUES ('a',1,'old'),('untouched',3,'keep'),('b',2,'backup')")
    sql(s"CREATE MATERIALIZED VIEW recent_feed $policy AS SELECT k,ts,v FROM recent_events")
    sql(s"CREATE MATERIALIZED VIEW archive_feed $policy AS SELECT k,ts,v FROM archive_events")
    val q = """WITH branch AS (
       | SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC,v) AS seq FROM recent_feed
       |), candidates AS (
       | SELECT k,ts,v,1 AS priority FROM branch WHERE seq=1
       | UNION ALL SELECT k,ts,v,2 AS priority FROM archive_feed
       |), ranked AS (
       | SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY priority,ts DESC,v) AS rn FROM candidates
       |) SELECT k,ts,v FROM ranked WHERE rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW event_winners $policy AS $q")
    def check(step: String): Unit = {
      refreshMv("recent_feed")
      refreshMv("archive_feed")
      refreshMv("event_winners")
      assertMvCorrect("event_winners", q)
      RefreshProfileCatalog
        .scanAll(spark)
        .exists(r => r.viewName.endsWith("event_winners") && r.stepName == step) shouldBe true
    }
    sql("UPDATE recent_events SET k='b' WHERE ts=4")
    sql("DELETE FROM recent_events WHERE k IS NULL")
    check("union_rank_keys")
    sql("INSERT INTO archive_events SELECT CAST(id AS STRING),5,'new' FROM range(1100)")
    // The change list contains a NULL key that no longer has a stored row.
    sql("INSERT INTO archive_events VALUES (NULL,6,'reappeared')")
    sql("DELETE FROM recent_events WHERE k='a'")
    check("union_rank_keys_merge")
  }

  it("maintains grouped ranks across a feed and a directly written UNION input") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE recent_resources(k STRING, tag STRING, t INT) USING DELTA")
    sql("CREATE TABLE other_resources(k STRING, tag STRING, t INT) USING DELTA")
    sql("INSERT INTO recent_resources VALUES ('a','red',6),('a','red',7),(NULL,'old',2)")
    sql("INSERT INTO other_resources VALUES ('A','blue',4),('b','green',3),(NULL,'new',4)")
    sql(s"CREATE MATERIALIZED VIEW recent_resources_mv $policy AS SELECT * FROM recent_resources")
    val q = """WITH events AS (
       | SELECT * FROM recent_resources_mv
       | UNION ALL SELECT lower(k),tag,t FROM other_resources
       |), latest AS (SELECT k,tag,MAX(t) t FROM events GROUP BY k,tag)
       |SELECT k,tag,ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC,tag) rn FROM latest""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW resource_ranks $policy AS $q")
    def check(): Unit = {
      refreshMv("recent_resources_mv")
      refreshMv("resource_ranks")
      assertMvCorrect("resource_ranks", q)
    }
    sql("UPDATE other_resources SET k='B' WHERE tag='blue'")
    sql("DELETE FROM recent_resources WHERE t=7 OR k IS NULL")
    check()
    sql("UPDATE recent_resources SET k='b' WHERE k='a'")
    check()
    sql("DELETE FROM other_resources WHERE tag='new'")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("resource_ranks") && r.stepName == "union_rank_keys") shouldBe 3
  }

  it("repairs both owners when a grouped winner moves, is replaced or disappears") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE devices(owner STRING, ts INT) USING DELTA")
    sql("CREATE TABLE deliveries(id STRING, owner STRING, ts INT, v INT) USING DELTA")
    sql("INSERT INTO devices VALUES ('a',1),('a',2),('b',2),('c',1),(NULL,1)")
    sql("INSERT INTO deliveries VALUES ('id','a',1,5),('ID','b',2,9),(NULL,'a',1,4)")
    sql(s"CREATE MATERIALIZED VIEW device_feed $policy AS SELECT * FROM devices")
    sql(s"CREATE MATERIALIZED VIEW delivery_feed $policy AS SELECT * FROM deliveries")
    val q = """WITH ranked AS (
       | SELECT owner,ts,ROW_NUMBER() OVER (PARTITION BY owner ORDER BY ts DESC) rn FROM device_feed
       |), latest AS (
       | SELECT MAX_BY(STRUCT(owner,v),STRUCT(ts,v,owner)) winner FROM delivery_feed GROUP BY LOWER(id)
       |), totals AS (
       | SELECT winner.owner owner,SUM(winner.v) total FROM latest GROUP BY winner.owner
       |) SELECT d.owner, d.ts, t.total FROM ranked d LEFT JOIN totals t ON d.owner=t.owner WHERE d.rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW owner_totals $policy AS $q")
    def check(): Unit = {
      Seq("device_feed", "delivery_feed", "owner_totals").foreach(refreshMv)
      assertMvCorrect("owner_totals", q)
    }
    sql("INSERT INTO devices VALUES ('b',3)")
    sql("INSERT INTO deliveries VALUES ('id','c',3,2),(NULL,'b',2,6)")
    check()
    sql("DELETE FROM deliveries WHERE ts=3 OR id IS NULL")
    check()
    sql("UPDATE deliveries SET id='other', owner='c' WHERE ts=2")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("owner_totals") && r.stepName == "joined_window_keys") shouldBe 3
  }

  it("uses the current left keys and both change feeds when an anti-join suppresses ranked rows") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE moves(old_k STRING, new_k STRING, t INT) USING DELTA")
    sql("CREATE TABLE known(k STRING) USING DELTA")
    sql("INSERT INTO moves VALUES ('Ab','dest',1),('ab','dest',2),('saved','keep',3),(NULL,'backup',7)")
    sql("INSERT INTO known VALUES ('saved'),(NULL)")
    sql(s"CREATE MATERIALIZED VIEW moves_mv $policy AS SELECT * FROM moves")
    sql(s"CREATE MATERIALIZED VIEW known_mv $policy AS SELECT * FROM known")
    val q = """WITH registry AS (SELECT DISTINCT lower(k) x FROM known_mv WHERE k IS NOT NULL),
      |candidates AS (
      | SELECT old_k k,t FROM moves_mv m WHERE old_k IS NOT NULL AND
      | NOT EXISTS (SELECT 1 FROM registry r WHERE r.x=lower(m.old_k))
      | UNION ALL SELECT new_k,t FROM moves_mv
      |), ranked AS (SELECT k,t,ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC) rn FROM candidates)
      |SELECT k,t FROM ranked WHERE rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW current_moves $policy AS $q")
    def check(): Unit = {
      refreshMv("moves_mv")
      refreshMv("known_mv")
      refreshMv("current_moves")
      assertMvCorrect("current_moves", q)
    }
    sql("INSERT INTO known VALUES ('AB'), ('ab')")
    check()
    sql("DELETE FROM known WHERE k='saved'")
    sql("UPDATE moves SET old_k='fresh',new_k='other' WHERE old_k='ab'")
    check()
    sql("DELETE FROM known WHERE k IS NOT NULL")
    sql("DELETE FROM moves WHERE old_k='Ab'")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("current_moves") && r.stepName == "union_rank_keys") shouldBe 3
  }

  it("finds ranked owners before the window when the lookup uses a different key") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE snapshots(k STRING, fk STRING, ts INT) USING DELTA")
    sql("CREATE TABLE lookup_rows(id STRING, tag STRING) USING DELTA")
    sql("INSERT INTO snapshots VALUES ('a','f',1),('a','g',2),('b','f',2),('c','g',1),(NULL,'x',4),('d',NULL,2)")
    sql("INSERT INTO lookup_rows VALUES ('f','F'),('g','G'),('g',NULL),(NULL,'old')")
    sql(s"CREATE MATERIALIZED VIEW history_feed $policy AS SELECT k,fk,ts FROM snapshots")
    sql(s"CREATE MATERIALIZED VIEW lookup_feed $policy AS SELECT * FROM lookup_rows")
    val q = """WITH ranked AS (
      | SELECT k,fk,ts,ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC,fk) AS rn FROM history_feed
      |)
      |SELECT a.k,a.fk,a.ts,b.tag FROM (SELECT * FROM ranked WHERE rn=1) a
      |LEFT JOIN lookup_feed b ON a.fk=b.id""".stripMargin
    val nullSafe = q.replace("a.fk=b.id", "a.fk <=> b.id")
    sql(s"CREATE MATERIALIZED VIEW ranked_nulls $policy AS $nullSafe")
    sql(s"CREATE MATERIALIZED VIEW ranked_owner $policy AS $q")
    sql(s"CREATE MATERIALIZED VIEW owner_copy $policy AS SELECT k,fk,ts,tag FROM ranked_owner")
    def check(): Unit = {
      Seq("history_feed", "lookup_feed", "ranked_owner", "owner_copy", "ranked_nulls").foreach(refreshMv(_))
      assertMvCorrect("ranked_nulls", nullSafe)
      assertMvCorrect("ranked_owner", q)
      assertMvCorrect("owner_copy", q)
    }
    sql("UPDATE lookup_rows SET id='x' WHERE id='g'")
    sql("UPDATE lookup_rows SET tag='new' WHERE id IS NULL")
    check()
    sql("UPDATE snapshots SET k='moved' WHERE k='a' AND ts=2")
    sql("DELETE FROM lookup_rows WHERE id='f'")
    check()
    sql("DELETE FROM snapshots WHERE k IS NULL")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("ranked_owner") && r.stepName == "joined_window_keys") shouldBe 3
  }

  it("keeps the native write when two ranks finish independently before a join") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE ratings(k STRING, ts INT, v INT) USING DELTA")
    sql("INSERT INTO ratings VALUES ('a',1,5),('b',2,1)")
    sql(s"CREATE MATERIALIZED VIEW ratings_feed $policy AS SELECT k,ts,v FROM ratings")
    val q = """WITH first_rank AS (
       | SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts,v) AS rn FROM ratings_feed
       |), last_rank AS (
       | SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC,v) AS rn FROM ratings_feed
       |) SELECT a.k, a.v AS first_v, b.v AS last_v FROM first_rank a LEFT JOIN last_rank b
       | ON a.k=b.k AND b.rn=1 WHERE a.rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW range_ratings $policy AS $q")
    sql("INSERT INTO ratings VALUES ('a',3,6)")
    refreshMv("ratings_feed")
    refreshMv("range_ratings")
    assertMvCorrect("range_ratings", q)
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("range_ratings"))
    steps.exists(s => s.stepName == "joined_window_keys" || s.stepName == "joined_window_keys_merge") shouldBe false
  }

  it("uses both feed images for nested ranks whose outer partition is a lookup join key") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE edits(s STRING, k STRING, ts INT) USING DELTA")
    sql("CREATE TABLE commits(s STRING, k STRING, ts INT, tag STRING) USING DELTA")
    sql("INSERT INTO edits VALUES ('m','X',1),('s','X',2),('t','Y',3),('u',NULL,4)")
    sql("INSERT INTO commits VALUES ('s','X',10,'old'),('s','X',20,'new'),('t','Y',10,'stay')")
    sql(s"CREATE MATERIALIZED VIEW edit_feed $policy AS SELECT s,k,ts FROM edits")
    sql(s"CREATE MATERIALIZED VIEW commit_feed $policy AS SELECT s,k,ts,tag FROM commits")
    val q = """WITH c AS (
       | SELECT * FROM (SELECT *,ROW_NUMBER() OVER (PARTITION BY s,k ORDER BY ts DESC,tag) AS r1
       |   FROM commit_feed) a WHERE r1=1
       |), ranked AS (
       | SELECT e.*,c.tag,ROW_NUMBER() OVER (PARTITION BY e.k ORDER BY e.ts DESC,e.s,c.tag) AS r2
       | FROM edit_feed e LEFT JOIN c ON e.s=c.s AND e.k=c.k
       |)
       |SELECT s,k,ts,tag FROM ranked WHERE r2=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW latest_edit $policy AS $q")
    val downstream = "SELECT k,tag FROM latest_edit"
    sql(s"CREATE MATERIALIZED VIEW edit_tags $policy AS $downstream")
    def check(): Unit = {
      refreshMv("edit_feed")
      refreshMv("commit_feed")
      refreshMv("latest_edit")
      refreshMv("edit_tags")
      assertMvCorrect("latest_edit", q)
      assertMvCorrect("edit_tags", s"SELECT k,tag FROM ($q)")
    }
    sql("DELETE FROM commits WHERE tag = 'new'")
    check()
    sql("UPDATE edits SET k=concat('Z',chr(39),'雪') WHERE s='s'")
    sql("UPDATE commits SET k=concat('Z',chr(39),'雪') WHERE s='s'")
    check()
    sql("DELETE FROM edits WHERE k IS NULL")
    check()
    // The middle update moves an owner. Both its old and new partitions must be repaired.
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("latest_edit"))
    steps.count(_.stepName == "window_partition_keys") shouldBe 3
    val scopes = steps.filter(_.stepName == "window_execution_scope").map(_.detail)
    scopes.count(_.startsWith("scope=affected_partitions;changed_keys=1;")) shouldBe 2
    scopes.count(_.startsWith("scope=affected_partitions;changed_keys=2;")) shouldBe 1
  }

  it("uses common fact keys to bound a joined summary but writes just the changed window partitions") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE periods_src(p INT,k INT,d INT,category STRING) USING DELTA")
    sql("CREATE TABLE events_src(p INT,k INT,day_id INT) USING DELTA")
    sql("INSERT INTO periods_src VALUES (1,1,1,'A'),(1,1,2,'A'),(1,1,2,'B'),(1,2,2,'B'),(2,1,2,'A')")
    sql("INSERT INTO events_src VALUES (1,1,1),(2,1,1)")
    sql(s"CREATE MATERIALIZED VIEW periods_feed $policy AS SELECT * FROM periods_src")
    sql(s"CREATE MATERIALIZED VIEW events_feed $policy AS SELECT * FROM events_src")
    val query = """WITH facts AS (
      | SELECT w.p,w.k,w.d,w.category,COUNT(e.day_id) n
      | FROM periods_feed w LEFT JOIN events_feed e
      | ON w.p=e.p AND w.k=e.k AND e.day_id<=w.d
      | GROUP BY w.p,w.k,w.d,w.category
      |)
      |SELECT w.p,w.k,w.d,w.category,t.n,MAX(t.n) OVER (PARTITION BY w.p,w.k,w.d) peak
      |FROM periods_feed w LEFT JOIN facts t
      |ON w.p=t.p AND w.k=t.k AND w.d=t.d AND w.category=t.category""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW daily_peaks $policy AS $query")
    def check(): Unit = {
      val start = mvDataVersion("daily_peaks")
      Seq("periods_feed", "events_feed", "daily_peaks").foreach(refreshMv)
      assertMvCorrect("daily_peaks", query)
      changesSince("daily_peaks", start).filter("d=1 OR p=2").count() shouldBe 0L
    }
    sql("INSERT INTO events_src VALUES (1,1,2),(1,1,2)")
    check()
    sql("UPDATE events_src SET k=2 WHERE day_id=2")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(r => r.viewName.endsWith("daily_peaks") && r.stepName == "window_shared_group_keys") shouldBe true
  }

  it("bounds a rank and its grouped companion by their shared parent without dropping join keys") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE task_src(k INT, part INT, attempt INT) USING DELTA")
    sql("CREATE TABLE labels_src(k INT, label STRING) USING DELTA")
    sql("INSERT INTO task_src VALUES (1,1,1),(1,1,2),(1,2,1),(1,NULL,4),(2,1,1),(3,2,3)")
    sql("INSERT INTO labels_src VALUES (1,'one'),(2,'two')")
    sql(s"CREATE MATERIALIZED VIEW task_feed $policy AS SELECT * FROM task_src")
    sql(s"CREATE MATERIALIZED VIEW labels_feed $policy AS SELECT * FROM labels_src")
    val query = """WITH items AS (
       | SELECT a.k, a.part, a.attempt, l.label FROM task_feed a LEFT JOIN labels_feed l ON a.k=l.k
       |), winners AS (
       | SELECT *,ROW_NUMBER() OVER (PARTITION BY k,part ORDER BY attempt DESC,label) AS rn FROM items
       |), counts AS (
       | SELECT k,part,COUNT(*) AS n FROM items GROUP BY k,part
       |)
       |SELECT w.k,w.part,w.attempt,w.label,g.n FROM winners w
       |JOIN counts g ON w.k=g.k AND w.part=g.part WHERE w.rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW task_summary $policy AS $query")
    def check(): Unit = {
      val start = mvDataVersion("task_summary")
      Seq("task_feed", "labels_feed", "task_summary").foreach(refreshMv)
      assertMvCorrect("task_summary", query)
      changesSince("task_summary", start).filter("k=3").count() shouldBe 0L
    }
    sql("DELETE FROM labels_src WHERE k=1")
    check()
    sql("UPDATE task_src SET k=2 WHERE k=1 AND attempt=2")
    sql("INSERT INTO labels_src VALUES (1,'new')")
    check()
  }

  it("repairs aggregate windows by product or mapping key and falls back when both sources change") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE rollups_src(product STRING, k INT, part INT, v INT) USING DELTA")
    sql("CREATE TABLE mapping_src(k INT, descr STRING) USING DELTA")
    sql("INSERT INTO rollups_src VALUES ('a',1,1,1),('a',1,2,2),('b',2,1,4),(NULL,1,3,7)")
    sql("INSERT INTO mapping_src VALUES (1,'one'), (2,'two')")
    sql(s"CREATE MATERIALIZED VIEW rollups_daily $policy AS SELECT * FROM rollups_src")
    sql(s"CREATE MATERIALIZED VIEW rollups_map $policy AS SELECT * FROM mapping_src")
    val q = """WITH slices AS (
       | SELECT product,k,part,min(v) AS lo FROM rollups_daily GROUP BY product,k,part
       |), groups_all AS (
       | SELECT product,min(v) AS lo FROM rollups_daily GROUP BY product
       |), w AS (
       | SELECT product,k,part,min(lo) OVER (PARTITION BY product,k) AS first_k,
       | min(lo) OVER (PARTITION BY product,k,part) AS first_part FROM slices
       |)
       |SELECT w.*,g.lo,m.descr FROM w LEFT JOIN rollups_map m ON w.k=m.k
       |LEFT JOIN groups_all g ON w.product=g.product""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW rollups_joined $policy AS $q")
    def check(): Unit = {
      Seq("rollups_daily", "rollups_map", "rollups_joined").foreach(refreshMv)
      assertMvCorrect("rollups_joined", q)
    }
    sql("UPDATE rollups_src SET product='b' WHERE product='a' AND part=1")
    sql("DELETE FROM rollups_src WHERE product IS NULL")
    check()
    sql("UPDATE mapping_src SET descr='other' WHERE k=1")
    check()
    def repairs: Int = RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("rollups_joined") && r.stepName == "joined_window_keys")
    // The mapping-only edit can be repaired by k. A rollup edit can
    // change every k for a product, so a mixed batch has no common key.
    repairs shouldBe 2
    sql("UPDATE rollups_src SET v=0 WHERE product='b' AND k=2")
    sql("UPDATE mapping_src SET descr='again' WHERE k=1")
    check()
    repairs shouldBe 2
  }

  it("replaces only changed dates in projected feeds and carries along unchanged duplicates") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE day_a(k INT, d DATE, value DOUBLE) USING DELTA")
    sql("CREATE TABLE day_b(k INT, d DATE, value DOUBLE) USING DELTA")
    sql("INSERT INTO day_a VALUES(1,DATE'2026-01-01',2.5D),(2,NULL,NULL),(3,DATE'2026-03-01',0D)")
    sql("INSERT INTO day_b VALUES(1,DATE'2026-01-01',2.5D),(1,DATE'2026-01-01',2.5D),(8,NULL,3D)")
    sql(s"CREATE MATERIALIZED VIEW active_days $policy AS SELECT * FROM day_a")
    sql(s"CREATE MATERIALIZED VIEW stable_days $policy AS SELECT * FROM day_b")
    val q = "SELECT d,k,value FROM active_days WHERE k>0 UNION ALL SELECT d,k,value FROM stable_days"
    sql(s"CREATE MATERIALIZED VIEW day_history $policy AS $q")
    val totals = "SELECT d,count(*) AS n FROM day_history GROUP BY d"
    sql(s"CREATE MATERIALIZED VIEW day_totals $policy AS $totals")
    def check(): Unit = {
      Seq("active_days", "stable_days", "day_history", "day_totals").foreach(refreshMv)
      assertMvCorrect("day_history", q)
      assertMvCorrect("day_totals", totals)
    }
    sql("UPDATE day_a SET d=DATE'2026-01-02' WHERE k=1")
    sql("DELETE FROM day_a WHERE d IS NULL")
    check()
    sql("UPDATE day_b SET d=NULL WHERE k=1")
    sql("UPDATE day_a SET k=-k WHERE k=3")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("day_history") && r.stepName == "union_date_affected_keys") shouldBe 2
  }

  it("replaces grouped window rows for all changed dates, including old and null keys") {
    sql("CREATE TABLE a_feed(id INT, ts TIMESTAMP, v INT) USING DELTA")
    sql("CREATE TABLE b_feed(id INT, ts TIMESTAMP, v INT) USING DELTA")
    sql("CREATE TABLE price(d DATE, multiplier INT) USING DELTA")
    sql("INSERT INTO a_feed VALUES(1, TIMESTAMP'2025-01-01 10:10:00', 1), (2, NULL, 3)")
    sql("INSERT INTO b_feed VALUES(3, TIMESTAMP'2025-01-02 12:00:00', 2)")
    sql("INSERT INTO price VALUES(DATE'2025-01-01', 2)")
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    val q = """WITH feeds AS (
      | SELECT id, CAST(ts AS DATE) AS d, v FROM a_feed
      | UNION ALL SELECT id, CAST(ts AS DATE) AS d, v FROM b_feed
      |), scored AS (
      | SELECT d, SUM(v) OVER (PARTITION BY id, d) AS s FROM feeds
      |)
      |SELECT a.d, MAX(a.s * COALESCE(b.multiplier, 1)) AS high
      |FROM scored a LEFT JOIN price b ON a.d = b.d
      |GROUP BY a.d""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW daily_score $policy AS $q")
    sql(s"CREATE MATERIALIZED VIEW totals $policy AS SELECT COUNT(*) AS n FROM daily_score")
    def check(): Unit = {
      refreshMv("daily_score")
      refreshMv("totals")
      assertMvCorrect("daily_score", q)
      assertMvCorrect("totals", s"SELECT COUNT(*) AS n FROM ($q)")
    }
    sql("INSERT INTO b_feed VALUES(1, TIMESTAMP'2025-01-01 11:10:00', 5), (2, NULL, 6)")
    check()
    sql("UPDATE a_feed SET ts=TIMESTAMP'2025-02-01 11:00:00' WHERE id=1")
    sql("DELETE FROM b_feed WHERE id=3")
    check()
    sql("UPDATE price SET multiplier=7")
    check()
    sql("DELETE FROM a_feed WHERE ts IS NULL")
    sql("DELETE FROM b_feed WHERE ts IS NULL")
    check()
    RefreshProfileCatalog.scanAll(spark).count(_.stepName == "group_window_affected_keys") shouldBe 4
  }

  it("bounds oversized group repairs by their physical partitions including nulls and moves") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE readings_src(k STRING, zone STRING, v INT) USING DELTA")
    sql("INSERT INTO readings_src VALUES ('other','west',0),('sibling','east',1),('unknown',NULL,2)")
    sql(
      "INSERT INTO readings_src SELECT 'untouched', concat('zone-', CAST(id AS STRING)), 0 FROM range(16)"
    )
    val q = """WITH ranges AS (
      |  SELECT k, zone, MAX(v) AS hi, MIN(v) AS lo, COUNT(*) AS n FROM readings_src GROUP BY k, zone
      |) SELECT k, zone, concat_ws('/',hi,lo) AS span, n FROM ranges""".stripMargin
    sql(
      s"CREATE MATERIALIZED VIEW readings_mv USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') PARTITIONED BY (zone) $policy AS $q"
    )
    val consumer = "SELECT k, zone, span FROM readings_mv"
    sql(s"CREATE MATERIALIZED VIEW readings_copy $policy AS $consumer")
    val backing = DeltaLog.forTable(spark, mvDataLocation("readings_mv"))
    def check(): Unit = {
      val before = backing.update()
      before.numOfFiles should be >= 19L
      val (files, _) = ParquetScanMetrics.measure(spark, backing.dataPath) {
        refreshMv("readings_mv")
      }
      files should be > 0L
      files should be < before.numOfFiles
      refreshMv("readings_copy")
      assertMvCorrect("readings_mv", q)
      assertMvCorrect("readings_copy", consumer)
    }
    sql("INSERT INTO readings_src SELECT cast(id AS STRING), IF(id % 2 = 0, 'east', NULL), 3 FROM range(131073)")
    check()
    sql("UPDATE readings_src SET zone = 'north' WHERE v = 3")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("readings_mv") && r.stepName == "stored_partition_groups") shouldBe 2
  }

  it("does not evaluate ANSI grouping keys for nonqualifying signed images") {
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.ansi.enabled" -> "true")) {
      val src = "urk_filtered_group_src"
      val mv  = "urk_filtered_group_mv"
      val query =
        s"SELECT count(*) AS n, k FROM (SELECT CAST(CAST(raw AS INT) AS STRING) AS k FROM $src WHERE keep) t GROUP BY k"
      sql(s"CREATE TABLE $src (raw STRING, keep BOOLEAN) USING DELTA")
      sql(s"INSERT INTO $src VALUES (NULL,true),('1',true)")
      sql(s"CREATE MATERIALIZED VIEW $mv PARTITIONED BY (k) REFRESH POLICY INCREMENTAL STRICT AS $query")
      val before = mvDataVersion(mv)
      sql(s"INSERT INTO $src VALUES ('bad',false),(NULL,true)")
      refreshMv(mv)
      assertMvCorrect(mv, query)
      changesSince(mv, before).where("k IS NOT NULL").count() shouldBe 0L
    }
  }

  it("repairs the hidden group of a MAX_BY struct when winners move or disappear") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE state_log(k STRING, ts INT, v STRING) USING DELTA")
    sql("INSERT INTO state_log VALUES ('a',1,'early'), ('a',3,NULL), (NULL,4,'nil'), ('b',NULL,'unknown')")
    sql(s"CREATE MATERIALIZED VIEW state_feed $policy AS SELECT k,ts,v FROM state_log")
    val q = """SELECT winner.* FROM (
      | SELECT MAX_BY(STRUCT(*), ts) AS winner FROM state_feed GROUP BY k
      |) AS latest""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW last_known REFRESH POLICY INCREMENTAL AS $q")
    sql(s"CREATE MATERIALIZED VIEW consumers $policy AS SELECT k,ts,v FROM last_known")
    def check(): Unit = {
      Seq("state_feed", "last_known", "consumers").foreach(refreshMv(_))
      assertMvCorrect("last_known", q)
      assertMvCorrect("consumers", q)
    }
    sql("INSERT INTO state_log VALUES ('b',1,'new'), ('a',2,'late'), (NULL,5,'more')")
    check()
    sql("UPDATE state_log SET k='moved' WHERE ts=3")
    sql("DELETE FROM state_log WHERE k IS NULL")
    check()
    sql("DELETE FROM state_log WHERE k='b' AND ts=1")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("last_known") && r.stepName == "group_winner_keys") shouldBe 3
  }

  it("refreshes projected extrema using visible keys on both a pinned source and a locked feed") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE scores_src(k STRING, ts INT, v INT) USING DELTA")
    sql("INSERT INTO scores_src VALUES ('a',1,3), ('a',2,5), ('b',3,2), (NULL,4,0)")
    sql(s"CREATE MATERIALIZED VIEW scores_feed $policy AS SELECT * FROM scores_src")
    val latest =
      """WITH winners AS (
        |  SELECT k, MAX_BY(STRUCT(v,ts), STRUCT(ts,v)) AS winner FROM scores_feed GROUP BY k
        |) SELECT k AS id, winner.v AS value, winner.ts AS observed FROM winners""".stripMargin
    val summary =
      """WITH grouped AS (
        |  SELECT k, ts % 2 AS bucket, MAX(v) AS hi, MIN(v) AS lo, COUNT(*) AS n
        |  FROM scores_src GROUP BY k, ts % 2
        |) SELECT k AS id, bucket, CONCAT_WS('/',hi,lo) AS span, n FROM grouped""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW recent_scores $policy AS $latest")
    sql(s"CREATE MATERIALIZED VIEW score_ranges $policy AS $summary")
    sql(s"CREATE MATERIALIZED VIEW range_reader $policy AS SELECT id,bucket,span,n FROM score_ranges")

    def check(): Unit = {
      Seq("scores_feed", "recent_scores", "score_ranges", "range_reader").foreach(refreshMv)
      assertMvCorrect("recent_scores", latest)
      assertMvCorrect("score_ranges", summary)
      assertMvCorrect("range_reader", summary)
    }

    sql("INSERT INTO scores_src VALUES ('a',5,9),('a',5,9),(NULL,6,3)")
    check()
    sql("UPDATE scores_src SET k='moved' WHERE ts=5")
    sql("DELETE FROM scores_src WHERE k='b' OR k IS NULL")
    check()
    val steps = RefreshProfileCatalog.scanAll(spark)
    steps.count(r => r.viewName.endsWith("recent_scores") && r.stepName == "group_winner_keys") shouldBe 2
    // score_ranges has a mixed (STRING, INT) key including NULL and retracted groups.
    steps.count(r => r.viewName.endsWith("score_ranges") && r.stepName == "group_winner_keys") shouldBe 2
  }

  it("repairs a nested pivot when a winner changes groups or disappears") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE offers_raw(id INT, owner STRING, ts INT, tier STRING, units INT) USING DELTA")
    sql(
      "INSERT INTO offers_raw VALUES (1,'a',1,'x',9),(2,'a',1,'x',1),(3,'a',1,'y',3),(4,NULL,2,'x',4),(5,'b',2,'x',5)"
    )
    sql(s"CREATE MATERIALIZED VIEW offers $policy AS SELECT * FROM offers_raw")
    val pivot =
      """WITH sizes AS (
        |  SELECT owner, ts, tier, MAX(units) AS v FROM offers GROUP BY owner, ts, tier
        |) SELECT owner, ts, MAX(IF(tier='x', CAST(v AS STRING), NULL)) AS x,
        |       MAX(IF(tier='y', CAST(v AS STRING), NULL)) AS y FROM sizes GROUP BY owner, ts""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW offer_pivot $policy AS $pivot")
    sql(s"CREATE MATERIALIZED VIEW offer_reader $policy AS SELECT * FROM offer_pivot")
    def check(): Unit = {
      Seq("offers", "offer_pivot", "offer_reader").foreach(refreshMv)
      assertMvCorrect("offer_pivot", pivot)
      assertMvCorrect("offer_reader", pivot)
    }
    sql("UPDATE offers_raw SET owner=NULL, ts=2 WHERE id=1")
    check()
    sql("DELETE FROM offers_raw WHERE id IN (1,5)")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("offer_pivot") && r.stepName == "group_winner_keys") shouldBe 2
  }

  it("repairs visible keys across a projected UNION without losing siblings or null keys") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE a_issues(k STRING, n INT) USING DELTA")
    sql("CREATE TABLE b_issues(k STRING, n INT) USING DELTA")
    sql("INSERT INTO a_issues VALUES ('X',1),('X',1),('X',2),(NULL,1)")
    sql("INSERT INTO b_issues VALUES ('X',1),('X',3),(NULL,2)")
    sql(s"CREATE MATERIALIZED VIEW issues_a_feed $policy AS SELECT k,n FROM a_issues")
    sql(s"CREATE MATERIALIZED VIEW issues_b_feed $policy AS SELECT k,n FROM b_issues")
    val q = """WITH issues AS (SELECT * FROM issues_a_feed UNION SELECT * FROM issues_b_feed)
      |SELECT CAST(k AS STRING) AS code, CAST(n AS INT) AS issue_count FROM issues""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW issues_mv $policy AS $q")
    def check(): Unit = {
      Seq("issues_a_feed", "issues_b_feed", "issues_mv").foreach(refreshMv(_))
      assertMvCorrect("issues_mv", q)
    }
    sql("UPDATE a_issues SET k=NULL WHERE n=2")
    check()
    sql("DELETE FROM a_issues WHERE n=1")
    sql("UPDATE b_issues SET k='moved' WHERE k IS NULL")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("issues_mv") && r.stepName == "union_group_keys") shouldBe 2
  }

  it("uses a visible UNION key when the only hidden grouping columns are flags") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE flags_a(k STRING, f BOOLEAN) USING DELTA")
    sql("CREATE TABLE flags_b(k STRING, f BOOLEAN) USING DELTA")
    sql("INSERT INTO flags_a VALUES ('X',true),('Y',true),('Y',false),(NULL,true)")
    sql("INSERT INTO flags_b VALUES ('X',true),('Y',NULL),('Z',true)")
    sql(s"CREATE MATERIALIZED VIEW feed_a_flags $policy AS SELECT * FROM flags_a")
    sql(s"CREATE MATERIALIZED VIEW feed_b_flags $policy AS SELECT * FROM flags_b")
    val q = """WITH u AS (SELECT * FROM feed_a_flags UNION SELECT * FROM feed_b_flags)
      |SELECT CAST(k AS STRING) AS id, CAST(f AS INT) AS active FROM u""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW flag_config $policy AS $q")
    def check(): Unit = {
      Seq("feed_a_flags", "feed_b_flags", "flag_config").foreach(refreshMv(_))
      assertMvCorrect("flag_config", q)
    }
    sql("UPDATE flags_a SET k=NULL WHERE k='Y' AND f")
    check()
    sql("DELETE FROM flags_a WHERE k='X'")
    sql("UPDATE flags_b SET f=FALSE WHERE k='Z'")
    check()
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("flag_config"))
    steps.count(_.stepName == "union_group_keys") shouldBe 2
  }

  it("repairs a UNION on its hidden keys before a many-to-one projection") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE north_ids(k STRING, tag STRING) USING DELTA")
    sql("CREATE TABLE south_ids(k STRING, tag STRING) USING DELTA")
    sql("INSERT INTO north_ids VALUES ('X','one'), ('x','one'), ('z','three'), (NULL,'nil'), (NULL,'X'), ('X',NULL)")
    sql("INSERT INTO south_ids VALUES ('X','one'), ('y','two'), ('y','two')")
    sql(s"CREATE MATERIALIZED VIEW north_feed $policy AS SELECT k,tag FROM north_ids")
    sql(s"CREATE MATERIALIZED VIEW south_feed $policy AS SELECT k,tag FROM south_ids")
    val q = """WITH identifiers AS (
      | SELECT k,tag FROM north_feed UNION SELECT k,tag FROM south_feed
      |)
      |SELECT CASE WHEN trim(k) RLIKE '^[A-Za-z]' THEN lower(trim(k)) ELSE NULL END AS code, lower(tag) AS tag
      |FROM identifiers""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW united_ids $policy AS $q")
    sql(s"CREATE MATERIALIZED VIEW id_copy $policy AS SELECT code,tag FROM united_ids")
    def check(): Unit = {
      Seq("north_feed", "south_feed", "united_ids", "id_copy").foreach(refreshMv(_))
      assertMvCorrect("united_ids", q)
      assertMvCorrect("id_copy", q)
    }
    // Hashing skips NULL fields. (NULL,'X') and ('X',NULL) collide, and the latter must survive.
    sql("DELETE FROM north_ids WHERE (k='X' AND tag IS NOT NULL) OR k IS NULL")
    check()
    sql("UPDATE south_ids SET k='X' WHERE k='y'")
    sql("UPDATE north_ids SET k=NULL WHERE k='x'")
    check()
    sql("INSERT INTO south_ids SELECT concat('d',cast(id AS STRING)), 'many' FROM range(1100)")
    check()
    // The compressed predicate must select the same buckets on both sides.
    // Include the NULL hash collision again, this time with an unchanged sibling.
    sql("INSERT INTO south_ids VALUES (NULL,'X')")
    sql("INSERT INTO south_ids SELECT concat('e',cast(id AS STRING)), 'many' FROM range(10040)")
    check()
    sql("DELETE FROM south_ids WHERE k LIKE 'e%' OR k IS NULL")
    check()
    // More than one MiB of hash values must use the relational repair.
    sql("INSERT INTO south_ids SELECT concat('f',cast(id AS STRING)), 'many' FROM range(131073)")
    check()
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("united_ids")).map(_.stepName)
    steps.count(_ == "union_group_keys") shouldBe 5
    steps.count(_ == "union_group_keys_merge") shouldBe 1
  }

  it("repairs a union of a window and a join when a direct source or its ranked feed changes") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE readings(k STRING, ts INT, v INT) USING DELTA")
    sql("CREATE TABLE ends(k STRING, ts INT, v INT) USING DELTA")
    sql("INSERT INTO readings VALUES ('a',1,10),('a',3,20),('b',1,5),(NULL,1,7)")
    sql("INSERT INTO ends VALUES ('a',4,0),('a',4,0),('c',4,1),(NULL,4,0)")
    sql(s"CREATE MATERIALIZED VIEW daily_feed $policy AS SELECT k,ts,v FROM readings")
    val q = """SELECT k,ts,LAG(v) OVER (PARTITION BY k ORDER BY ts,v) AS previous_v FROM daily_feed
      |UNION ALL
      |SELECT e.k,e.ts,e.v FROM ends e JOIN (SELECT DISTINCT k FROM daily_feed) d ON e.k=d.k""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW all_events $policy AS $q")
    def check(): Unit = {
      refreshMv("daily_feed")
      refreshMv("all_events")
      assertMvCorrect("all_events", q)
    }
    sql("INSERT INTO readings VALUES ('a',2,14),('c',1,3),(NULL,2,9)")
    check()
    sql("UPDATE ends SET k='b' WHERE k='a'")
    check()
    sql("DELETE FROM readings WHERE k='c' OR k IS NULL")
    sql("DELETE FROM ends WHERE k='b'")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("all_events") && r.stepName == "union_rank_keys") shouldBe 3
  }

  it("uses every affected lookup key from a self-join, including the old side of a move") {
    sql("CREATE TABLE child_feed(k INT, d INT, parent INT) USING DELTA")
    sql("CREATE TABLE parent_feed(k INT, d INT, parent INT) USING DELTA")
    sql("INSERT INTO child_feed VALUES(1, 1, 10), (1, 1, 10), (2, NULL, 11)")
    sql("INSERT INTO parent_feed VALUES(10, 1, 20)")
    val q = """WITH feeds AS (
      | SELECT k,d,parent FROM child_feed UNION ALL SELECT k,d,parent FROM parent_feed
      |)
      |SELECT a.k, a.d, b.parent AS ancestor
      |FROM feeds a LEFT JOIN feeds b ON a.parent=b.k AND a.d <=> b.d""".stripMargin
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE MATERIALIZED VIEW hierarchy $policy AS $q")
    val counts = "SELECT d, COUNT(ancestor) AS n FROM hierarchy GROUP BY d"
    sql(s"CREATE MATERIALIZED VIEW hierarchy_counts $policy AS $counts")
    def check(): Unit = {
      refreshMv("hierarchy")
      refreshMv("hierarchy_counts")
      assertMvCorrect("hierarchy", q)
      assertMvCorrect("hierarchy_counts", counts)
    }
    sql("INSERT INTO parent_feed VALUES (10, 1, 30), (11, NULL, 40)")
    check()
    sql("UPDATE parent_feed SET d=2 WHERE parent=30")
    check()
    sql("DELETE FROM parent_feed WHERE parent=20")
    check()
    RefreshProfileCatalog.scanAll(spark).count(_.stepName == "union_lookup_affected_keys") shouldBe 3
  }

  it("fuses inserts from UNION ALL arms but keeps ordinary grouped repair on retractions") {
    sql("CREATE TABLE a_amounts(k INT, v BIGINT) USING DELTA")
    sql("CREATE TABLE b_amounts(k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO a_amounts VALUES(1, 3), (2, NULL), (NULL, 2)")
    sql("INSERT INTO b_amounts VALUES(1, 2), (2, NULL)")
    val q = """WITH feeds AS (
      | SELECT k,v FROM a_amounts UNION ALL SELECT k,v FROM b_amounts
      |)
      |SELECT k, SUM(v) AS total, CASE WHEN k=1 THEN MAX(v)>=5 ELSE SUM(v)>=5 END AS flag
      |FROM feeds GROUP BY k""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW combined REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv("combined")
      assertMvCorrect("combined", q)
    }
    sql("INSERT INTO b_amounts VALUES(1, 5), (1, 5), (2, 6), (NULL, 2)")
    sql("INSERT INTO a_amounts VALUES(1, 1), (2, NULL)")
    check()
    sql("INSERT INTO a_amounts VALUES(1, 1), (2, 3)")
    check()
    sql("DELETE FROM b_amounts WHERE v=5")
    sql("INSERT INTO a_amounts VALUES(1, 1)")
    check()
    val inlined = RefreshProfileCatalog
      .scanAll(spark)
      .count(r =>
        r.viewName.endsWith("combined") && r.stepName == "execute_refresh_sql_stmt" && r.detail
          .contains("stmt_kind=view_delta_inlined")
      )
    inlined shouldBe 2
  }
}
