package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.plans.logical.{Distinct, Sort}
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  DeltaCommitClassifier,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  RefreshProfileCatalog
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class WindowSliceCdfSpec extends IvmParitySpecBase("window-slice") with CdfMode {
  private def deleteVectors = "spark.databricks.delta.delete.deletionVectors.persistent"

  override protected def extraSparkConf: Map[String, String] = Map(
    // Exercise the slice writer rather than replacing located rows with a MERGE deletion vector.
    "spark.databricks.delta.merge.deletionVectors.persistent"   -> "false",
    deleteVectors                                               -> "true",
    "spark.sql.shuffle.partitions"                              -> "8",
    FeatureGate.ProfileRefreshKey                               -> "true",
    FeatureGate.WindowSnapshotCacheEnabledKey                   -> "true",
    "spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true"
  )
  it("uses the empty feed of an offset-only commit while repairing the other input") {
    sql("CREATE TABLE slice_offsets (g STRING, ts INT) USING DELTA")
    sql("CREATE TABLE slice_updates (id STRING, ts INT) USING DELTA")
    sql("INSERT INTO slice_offsets VALUES ('a',1),('a',2),('stable',9)")
    sql("INSERT INTO slice_updates VALUES ('a',3),('x',1)")
    val q = """WITH l AS (
      | SELECT g,ts,ROW_NUMBER() OVER (PARTITION BY g ORDER BY ts) AS rn FROM slice_offsets
      |), r AS (
      | SELECT id,ts,ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM slice_updates
      |)
      |SELECT COALESCE(r.id,l.g) AS k,l.ts AS began,r.ts AS finished
      |FROM (SELECT * FROM l WHERE rn=1) l FULL JOIN (SELECT * FROM r WHERE rn=1) r ON l.g=r.id""".stripMargin
    val view = "offset_only_rank"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $q")
    val version = mvDataVersion(view)
    val path    = sql("DESCRIBE DETAIL slice_offsets").head().getAs[String]("location")
    def offset(i: Long): Unit = {
      spark
        .range(0)
        .selectExpr("CAST(id AS STRING) g", "CAST(id AS INT) ts")
        .write
        .format("delta")
        .mode("append")
        .option("txnAppId", "offsets")
        .option("txnVersion", i)
        .save(path)
    }
    offset(1L)
    refreshMv(view)
    mvDataVersion(view) shouldBe version
    offset(2L)
    sql("INSERT INTO slice_updates VALUES ('a',4)")
    refreshMv(view)
    assertMvCorrect(view, q)
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation(view))
      .where("k = 'stable'")
      .count() shouldBe 0L
    sql("INSERT INTO slice_offsets VALUES ('a',0)")
    refreshMv(view)
    assertMvCorrect(view, q)
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(view))
    steps.count(_.stepName == "window_slice_replace") shouldBe 2
    steps.count(s => s.stepName == "window_execution_scope" && s.detail.contains("changed_keys=0")) shouldBe 1

    // A single winner can still exceed the writer budget after staging.
    sql("INSERT INTO slice_updates SELECT repeat('w',256),5")
    RefreshProfileCatalog.removeAll(spark)
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.files.openCostInBytes" -> "128")) { refreshMv(view) }
    assertMvCorrect(view, q)
    val wide = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(view))
    wide.count(_.stepName == "window_slice_replace") shouldBe 1
    wide.exists(_.stepName == "slice_compact_writers") shouldBe false

    sql("INSERT INTO slice_updates VALUES (CAST(X'80' AS STRING),6)")
    refreshMv(view)
    assertMvCorrect(view, q)
    sql("UPDATE slice_updates SET id=CAST(X'EFBFBD' AS STRING) WHERE hex(id)='80'")
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true")) {
      refreshMv(view)
    }
    assertMvCorrect(view, q)
  }

  it("restricts whole-target windows on either side of a full outer join to the coalesced partition") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE starts(g STRING, ts INT) USING DELTA")
    sql("CREATE TABLE slice_ends(id STRING, ts INT) USING DELTA")
    sql("INSERT INTO starts VALUES ('a',1),('a',2),('b',2),('stable',9),(NULL,0)")
    sql("INSERT INTO slice_ends VALUES ('a',3),('x',1),(NULL,7)")
    sql(s"CREATE MATERIALIZED VIEW start_feed $policy AS SELECT * FROM starts")
    sql(s"CREATE MATERIALIZED VIEW end_feed $policy AS SELECT * FROM slice_ends")
    val q = """WITH l AS (
      | SELECT g,ts,ROW_NUMBER() OVER (PARTITION BY g ORDER BY ts) AS rn FROM start_feed
      |), r AS (
      | SELECT id,ts,ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM end_feed
      |)
      |SELECT COALESCE(r.id,l.g) AS k,l.ts AS began,r.ts AS finished
      |FROM (SELECT * FROM l WHERE rn=1) l FULL OUTER JOIN (SELECT * FROM r WHERE rn=1) r ON l.g=r.id""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW ranked_process $policy AS $q")
    def check(replacing: Boolean = false): Unit = {
      val start = mvDataVersion("ranked_process")
      Seq("start_feed", "end_feed", "ranked_process").foreach(refreshMv)
      spark.conf.get(deleteVectors) shouldBe "true"
      assertMvCorrect("ranked_process", q)
      val cdf = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", start + 1)
        .load(mvDataLocation("ranked_process"))
      cdf.where("k='stable'").count() shouldBe 0L
      if (replacing) {
        mvDataVersion("ranked_process") shouldBe start + 1
        val changes = cdf.select("k", "finished", "_change_type").collect().toSeq
        changes should contain theSameElementsAs Seq(
          org.apache.spark.sql.Row("fresh", 7, "delete"),
          org.apache.spark.sql.Row("fresh", 8, "insert")
        )
      }
    }
    sql("INSERT INTO slice_ends VALUES ('b',4),('x',3),(NULL,10)")
    check()
    // Both changes are inserts. Only the new group can bypass replacement.
    sql("INSERT INTO slice_ends VALUES ('fresh',7)")
    check()
    sql("INSERT INTO slice_ends VALUES ('fresh',8)")
    check(replacing = true)
    sql("UPDATE starts SET g='x' WHERE ts=1")
    sql("DELETE FROM slice_ends WHERE id='b' OR id IS NULL")
    check()
    sql("DELETE FROM starts WHERE g='a'")
    check()
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("ranked_process")).map(_.stepName)
    steps.count(_ == "window_slice_replace") shouldBe 5
    if (spark.version.startsWith("4.")) {
      steps.count(_ == "slice_append") shouldBe 1
      steps.count(_ == "slice_file_replacement") shouldBe 2
    }
  }

  it("uses a repeated normalized partition expression without narrowing to the original string") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE observations(code STRING, ts INT) USING DELTA")
    sql("INSERT INTO observations VALUES ('A',1),(' a ',2),('untouched',3),(NULL,9)")
    sql(s"CREATE MATERIALIZED VIEW observation_feed $policy AS SELECT * FROM observations")
    val q = """WITH ranked AS (
      | SELECT *,ROW_NUMBER() OVER (PARTITION BY LOWER(TRIM(code)) ORDER BY ts DESC, code) rn FROM observation_feed
      |) SELECT LOWER(TRIM(code)) AS k,ts FROM ranked WHERE rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW normalized_latest $policy AS $q")
    val start = mvDataVersion("normalized_latest")
    sql("UPDATE observations SET code=' B ' WHERE ts=2")
    sql("DELETE FROM observations WHERE code IS NULL")
    refreshMv("observation_feed")
    refreshMv("normalized_latest")
    assertMvCorrect("normalized_latest", q)
    val cdf = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1)
      .load(mvDataLocation("normalized_latest"))
    cdf.where("k='untouched'").count() shouldBe 0L
  }

  it("covers both old and new parent groups when a ranked winner moves on delete") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE slice_snapshots(k STRING, owner STRING, t INT, n INT) USING DELTA")
    sql("INSERT INTO slice_snapshots VALUES ('x','a',1,5),('x','b',2,3),('x','b',3,2),('y','keep',1,8)")
    sql(s"CREATE MATERIALIZED VIEW snapshot_feed $policy AS SELECT * FROM slice_snapshots")
    val q = """WITH ranked AS (
      | SELECT k,owner,n,ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, owner, n) AS rn FROM snapshot_feed
      |) SELECT owner,SUM(n) AS units,0 AS failed FROM ranked WHERE rn=1 GROUP BY owner""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW owner_rollup $policy AS $q")
    val start = mvDataVersion("owner_rollup")
    sql("DELETE FROM slice_snapshots WHERE t>=2")
    refreshMv("snapshot_feed")
    refreshMv("owner_rollup")
    assertMvCorrect("owner_rollup", q)
    sql("INSERT INTO slice_snapshots VALUES ('x',NULL,4,0)")
    refreshMv("snapshot_feed")
    refreshMv("owner_rollup")
    assertMvCorrect("owner_rollup", q)
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1)
      .load(mvDataLocation("owner_rollup"))
      .where("owner='keep'")
      .count() shouldBe 0L
  }

  it("propagates signed lookup changes through both hops to the ranked owner") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE requests(id STRING, tag STRING, t INT) USING DELTA")
    sql("CREATE TABLE roles(tag STRING, team STRING, t INT) USING DELTA")
    sql("CREATE TABLE labels(team STRING, label STRING, t INT) USING DELTA")
    sql("INSERT INTO requests VALUES ('x','a',1),('x','b',2),('keep','c',1)")
    sql("INSERT INTO roles VALUES ('a','t1',1),('b','t2',1),('c','t3',1)")
    sql("INSERT INTO labels VALUES ('t1','1',1),('t2','2',1),('t3','3',1)")
    sql(s"CREATE MATERIALIZED VIEW role_feed $policy AS SELECT * FROM roles")
    sql(s"CREATE MATERIALIZED VIEW label_feed $policy AS SELECT * FROM labels")
    val q = """WITH a AS (
      | SELECT id,tag,ROW_NUMBER() OVER(PARTITION BY id ORDER BY t DESC, tag) AS rn FROM requests
      |), b AS (
      | SELECT tag,team,ROW_NUMBER() OVER(PARTITION BY tag ORDER BY t DESC, team) AS rn FROM role_feed
      |), c AS (
      | SELECT team,label,ROW_NUMBER() OVER(PARTITION BY team ORDER BY t DESC, label) AS rn FROM label_feed
      |), active AS (
      | SELECT b.tag,c.label FROM (SELECT * FROM b WHERE rn=1) b LEFT JOIN (SELECT * FROM c WHERE rn=1) c ON b.team=c.team
      |)
      |SELECT COALESCE(a.id,'-') AS public_id, active.label FROM (SELECT * FROM a WHERE rn=1) a
      |LEFT JOIN active ON a.tag=active.tag""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW request_labels $policy AS $q")
    val start = mvDataVersion("request_labels")
    def check(): Unit = {
      Seq("role_feed", "label_feed", "request_labels").foreach(refreshMv)
      assertMvCorrect("request_labels", q)
    }
    sql("DELETE FROM labels WHERE team='t2'")
    check()
    sql("UPDATE roles SET team='t1' WHERE tag='b'")
    sql("INSERT INTO labels VALUES ('t1','next',2)")
    sql("INSERT INTO requests VALUES ('new','b',2)")
    check()
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1)
      .load(mvDataLocation("request_labels"))
      .where("public_id='keep'")
      .count() shouldBe 0L
  }

  private def joinedRank(view: String, pinned: Boolean): String = {
    sql(s"CREATE TABLE ${view}_facts(id INT, rev INT) USING DELTA")
    sql(s"INSERT INTO ${view}_facts VALUES (1,1),(2,1)")
    sql(s"CREATE TABLE ${view}_dim(id INT, label STRING) USING DELTA")
    sql(s"INSERT INTO ${view}_dim VALUES (1,'changed'),(2,'stable')")
    val pin =
      if (pinned) " VERSION AS OF " + sql(s"DESCRIBE HISTORY ${view}_dim").selectExpr("max(version)").head().getLong(0)
      else ""
    val query = s"""WITH ranked AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY id ORDER BY rev DESC) rn FROM ${view}_facts
      |), labels AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY id ORDER BY label) rn FROM ${view}_dim$pin
      |)
      |SELECT COALESCE(r.id,d.id) AS id,r.rev,d.label FROM (SELECT * FROM ranked WHERE rn=1) r
      |FULL JOIN (SELECT * FROM labels WHERE rn=1) d ON r.id=d.id""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(s"INSERT INTO ${view}_facts VALUES (1,2)")
    query
  }

  it("rejects a snapshot-pinned lookup without leaving a durable operation guard") {
    val view = "slice_pin"
    joinedRank(view, pinned = true)
    val id      = spark.sessionState.sqlParser.parseTableIdentifier(view)
    val version = mvDataVersion(view)
    val before  = MvCatalog.lookup(spark, id).get.changeWatermarks
    intercept[IllegalStateException](refreshMv(view)).getMessage should include("complete signed window input cut")
    MvCommandHelper.hasPinnedOperationGuard(spark, id) shouldBe false
    mvDataVersion(view) shouldBe version
    MvCatalog.lookup(spark, id).get.changeWatermarks shouldBe before
  }

  it("does not repair a lagging cursor on a same-version lookup replacement") {
    val view  = "slice_rebound"
    val query = joinedRank(view, pinned = false)
    refreshMv(view)
    assertMvCorrect(view, query)
    val id       = spark.sessionState.sqlParser.parseTableIdentifier(view)
    def metadata = MvCatalog.lookup(spark, id).get
    val fact     = metadata.sourceTables.find(_.endsWith("slice_rebound_facts")).get
    val dim      = "slice_rebound_dim"
    val version  = DeltaCommitClassifier.latestVersion(spark, dim)
    sql(s"DROP TABLE $dim")
    sql(s"CREATE TABLE $dim(id INT, label STRING) USING DELTA")
    sql(s"INSERT INTO $dim VALUES (1,'replaced')")
    DeltaCommitClassifier.latestVersion(spark, dim) shouldBe version
    CdfWatermarkCatalog.put(spark, view, fact, DeltaCommitClassifier.latestVersion(spark, fact) - 1)
    def state   = (metadata, mvDataVersion(view), CdfWatermarkCatalog.getAll(spark, view, metadata.sourceTables))
    val before  = state
    val refused = intercept[AnalysisException](refreshMv(view)).getMessage
    refused should include("MATERIALIZED_VIEW_SOURCE_REPLACED")
    refused should include("INCREMENTAL STRICT")
    state shouldBe before
  }

  private def tokenRanks(tokens: String, sizes: String): String =
    s"""WITH tokens AS ($tokens),
       |r AS (SELECT *,ROW_NUMBER() OVER(PARTITION BY n ORDER BY rev DESC) rn FROM tokens),
       |d AS (SELECT *,ROW_NUMBER() OVER(PARTITION BY n ORDER BY label) rn FROM $sizes)
       |SELECT COALESCE(r.n,d.n) AS n,r.rev,d.label FROM (SELECT * FROM r WHERE rn=1) r
       |FULL JOIN (SELECT * FROM d WHERE rn=1) d ON r.n=d.n""".stripMargin

  it("filters both signed images before evaluating an ANSI partition key") {
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.ansi.enabled" -> "true")) {
      sql("CREATE TABLE slice_guarded(s STRING, rev INT, active BOOLEAN) USING DELTA")
      sql("INSERT INTO slice_guarded VALUES ('1',1,true),('2',2,true)")
      sql("CREATE TABLE slice_guard_labels(n INT, label STRING) USING DELTA")
      sql("INSERT INTO slice_guard_labels VALUES (1,'first'),(2,'stable')")
      val derived = "SELECT DISTINCT s,rev,active FROM slice_guarded ORDER BY rev"
      val ranks = Seq("slice_guard_rank" -> "slice_guarded", "slice_guard_distinct" -> s"($derived) t").map {
        case (view, input) =>
          val query = tokenRanks(s"SELECT CAST(s AS INT) AS n,rev FROM $input WHERE active", "slice_guard_labels")
          sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
          view -> query
      }
      val plan = sql(ranks.last._2).queryExecution.analyzed
      plan.exists(_.isInstanceOf[Distinct]) shouldBe true
      plan.exists(_.isInstanceOf[Sort]) shouldBe true
      def check(): Unit = ranks.foreach { case (view, query) =>
        refreshMv(view)
        assertMvCorrect(view, query)
      }
      sql("INSERT INTO slice_guarded VALUES ('bad',4,false),('bad',4,false),('inactive',5,false)")
      ranks.foreach { case (view, _) =>
        val version = mvDataVersion(view)
        refreshMv(view)
        mvDataVersion(view) shouldBe version
      }
      sql("UPDATE slice_guarded SET s='1',active=true WHERE rev=4")
      check()
      sql("UPDATE slice_guarded SET s='bad',active=false WHERE rev=4")
      check()
    }
  }

  it("rejects a change to the meaning of a null size key before consuming the deletion") {
    val setting = "spark.sql.legacy.sizeOfNull"
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.ansi.enabled" -> "false", setting -> "true")) {
      sql("CREATE TABLE slice_tokens(s STRING, rev INT) USING DELTA")
      sql("INSERT INTO slice_tokens VALUES (NULL,1),(NULL,2),('a,b',3)")
      sql("CREATE TABLE slice_sizes(n INT, label STRING) USING DELTA")
      sql("INSERT INTO slice_sizes VALUES (-1,'missing'),(2,'stable')")
      val query = tokenRanks("SELECT size(split(s, ',')) AS n,rev FROM slice_tokens", "slice_sizes")
      val view  = "slice_size_rank"
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
      sql("DELETE FROM slice_tokens WHERE rev=2")
      val version = mvDataVersion(view)
      MvCommandHelper.withSessionConf(spark, Map(setting -> "false")) {
        intercept[WindowPartitionKeys.Unproven](refreshMv(view))
      }
      mvDataVersion(view) shouldBe version
      refreshMv(view)
      assertMvCorrect(view, query)
    }
  }

  it("retains the compiler generation and cost hint when publishing a scoped window cut") {
    restartSpark(
      extraSparkConf ++ Map(
        FeatureGate.CompileClassificationCacheEnabledKey -> "true",
        FeatureGate.CostModelEnabledKey                  -> "true"
      )
    )
    val view       = "slice_cache"
    val query      = joinedRank(view, pinned = false)
    val id         = spark.sessionState.sqlParser.parseTableIdentifier(view)
    def properties = MvCatalog.lookup(spark, id).get.properties
    val generation = "_ivm_compile_cache_generation"
    val initial    = properties(generation)
    MvCatalog.updateProperties(spark, id, properties.updated(generation, "obsolete") - MvMetadata.LastCostModelHintKey)
    refreshMv(view)
    assertMvCorrect(view, query)
    properties(generation) shouldBe initial
    properties.get(MvMetadata.LastCostModelHintKey) should not be empty
    sql(s"INSERT INTO ${view}_facts VALUES (1,3)")
    refreshMv(view)
    assertMvCorrect(view, query)
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(view))
    steps.count(_.stepName == WindowPartitionKeys.Step) shouldBe 2
    steps.exists(s =>
      s.stepName == "generate_refresh_sql.compile" && s.detail.contains("compile_cache_hit=true")
    ) shouldBe true
  }
}
