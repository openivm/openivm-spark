package org.openivm.spark.commands

import java.time.Instant

import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.delta.DeltaOperations
import org.apache.spark.sql.delta.clustering.ClusteringMetadataDomain
import org.openivm.spark.common.{
  CdfChangeBatch,
  ChangeWatermark,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  RefreshProfileCatalog
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class PublishedSourceStateCdfSpec extends IvmParitySpecBase("published-source-state") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                             -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                      -> "false",
    FeatureGate.WindowSinglePassReplaceEnabledKey             -> "true",
    FeatureGate.GroupedWindowStateEnabledKey                  -> "true",
    "spark.sql.session.timeZone"                              -> "UTC",
    "spark.databricks.delta.allowArbitraryProperties.enabled" -> "true",
    "spark.sql.parquet.vorder.default"                        -> "false"
  )

  private val hash  = "0123456789abcdef0123456789abcdef"
  private val start = Instant.parse("2026-03-06T10:00:00Z")

  private def meta(view: String): MvMetadata =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  private def create(view: String, query: String): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()
    ()
  }

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def steps(view: String, step: String): Int =
    RefreshProfileCatalog.scanAll(spark).count(r => r.viewName.split('.').last == view && r.stepName == step)

  it("publishes a partitioned aggregate and its declared Delta properties in the first commit") {
    sql("CREATE TABLE pss_layout_src (region STRING, day INT, v INT) USING DELTA")
    sql("INSERT INTO pss_layout_src VALUES ('west',1,4),('west',1,5),(NULL,2,6)")
    val body = "SELECT region,day,SUM(v) AS total FROM pss_layout_src GROUP BY region,day"
    sql(
      "CREATE MATERIALIZED VIEW pss_layout_mv TBLPROPERTIES ('openivm.publish.table'='pss_layout_out'," +
        "'openivm.publish.replace'='true','delta.enableChangeDataFeed'='true','delta.checkpointInterval'='17') " +
        s"PARTITIONED BY (day,region) REFRESH POLICY INCREMENTAL STRICT AS $body"
    )
    val log   = DeltaTableVersion.registeredDeltaLogOption(spark, "pss_layout_out").get
    val first = log.update()
    first.version shouldBe 0L
    first.metadata.partitionColumns shouldBe Seq("day", "region")
    first.metadata.configuration("delta.enableChangeDataFeed") shouldBe "true"
    first.metadata.configuration("delta.checkpointInterval") shouldBe "17"
    first.metadata.configuration should not contain key(PublishedTable.Table)
    assertMvCorrect("pss_layout_out", body)
    sql("INSERT INTO pss_layout_src VALUES ('west',1,7),('east',2,8)")
    refreshMv("pss_layout_mv")
    val next = log.update()
    next.metadata.id shouldBe first.metadata.id
    next.version shouldBe 1L
    assertMvCorrect("pss_layout_out", body)
  }

  it("sets public clustering columns in declaration order without changing an existing table's layout") {
    sql("CREATE TABLE pss_cluster_src (k INT, v STRING) USING DELTA")
    sql("INSERT INTO pss_cluster_src VALUES (1,'a'),(1,'a'),(2,NULL)")
    val body = "SELECT DISTINCT k,v FROM pss_cluster_src"
    def publish(view: String, table: String, layout: String = "CLUSTER BY (v,k)", options: String = ""): Unit =
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('openivm.publish.table'='$table'," +
          s"'openivm.publish.replace'='true','delta.checkpointInterval'='17','delta.parquet.vorder.enabled'='true'$options) $layout AS $body"
      )
    publish("pss_cluster_mv", "pss_cluster_out")
    val log   = DeltaTableVersion.registeredDeltaLogOption(spark, "pss_cluster_out").get
    val first = log.update()
    first.version shouldBe 0L
    first.metadata.configuration("delta.parquet.vorder.enabled") shouldBe "true"
    ClusteringMetadataDomain.fromSnapshot(first).get.clusteringColumns shouldBe Seq(Seq("v"), Seq("k"))
    sql("INSERT INTO pss_cluster_src VALUES (3,'c')")
    refreshMv("pss_cluster_mv")
    log.update().metadata.id shouldBe first.metadata.id
    assertMvCorrect("pss_cluster_out", body)
    publish("pss_custom_mv", "pss_custom", "PARTITIONED BY (v)", ",'openivm.publish.clusterBy'='k, v'")
    val custom = DeltaTableVersion.registeredDeltaLogOption(spark, "pss_custom").get.update()
    custom.metadata.partitionColumns shouldBe empty
    ClusteringMetadataDomain.fromSnapshot(custom).get.clusteringColumns shouldBe Seq(Seq("k"), Seq("v"))
    assertMvCorrect("pss_custom", body)
    spark.sql(
      "CREATE TABLE pss_existing (v STRING, k INT) USING DELTA PARTITIONED BY (v) " +
        "TBLPROPERTIES ('delta.checkpointInterval'='7','delta.enableChangeDataFeed'='true','delta.enableDeletionVectors'='true')"
    )
    sql("INSERT INTO pss_existing VALUES ('old',1),(NULL,2)")
    publish("pss_existing_mv", "pss_existing", options = ",'delta.enableChangeDataFeed'='false'")
    val existing = DeltaTableVersion.registeredDeltaLogOption(spark, "pss_existing").get.update()
    existing.metadata.partitionColumns shouldBe Seq("v")
    existing.metadata.configuration("delta.checkpointInterval") shouldBe "17"
    existing.metadata.configuration("delta.parquet.vorder.enabled") shouldBe "true"
    existing.metadata.configuration("delta.enableChangeDataFeed") shouldBe "false"
    assertMvCorrect("pss_existing", body)
  }

  it("routes tied backing rows to the same writers after a shuffled input is replayed in reverse") {
    val conf = Map("spark.sql.shuffle.partitions" -> "4", "spark.sql.adaptive.enabled" -> "false")
    MvCommandHelper.withSessionConf(spark, conf) {
      def writers(direction: String) = {
        val rows = sql(s"SELECT 1 AS d, id, map(1, id) AS payload FROM range(0, 128, 1, 1) SORT BY id $direction")
        BackingWrite.load(rows, Seq("d")).selectExpr("id", "spark_partition_id() AS writer")
      }
      val forward = writers("ASC")
      val reverse = writers("DESC")
      forward.select("writer").distinct().count() should be > 1L
      forward.exceptAll(reverse).count() shouldBe 0L
      reverse.exceptAll(forward).count() shouldBe 0L
    }
  }

  it("range-sorts the backing load by the public alias and keeps refresh files ordered without compaction") {
    val view = "pss_ordered_mv"
    val body = "SELECT d AS `_day`, n FROM pss_ordered_src"
    sql("CREATE TABLE pss_ordered_src (d INT, n BIGINT) USING DELTA")
    sql("INSERT INTO pss_ordered_src SELECT CAST(id % 100 AS INT), id FROM range(10000)")
    val compact = "spark.databricks.delta.autoCompact.enabled"
    val settings = Map(
      "spark.sql.shuffle.partitions"                   -> "4",
      "spark.sql.adaptive.enabled"                     -> "false",
      "spark.databricks.delta.autoCompact.minNumFiles" -> "2",
      compact                                          -> "true",
      WriteSizing.OptimizedWrite                       -> "true"
    )
    MvCommandHelper.withSessionConf(spark, settings) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('openivm.publish.table'='pss_ordered_out'," +
          s"'openivm.publish.clusterBy'='_day') REFRESH POLICY INCREMENTAL STRICT AS $body"
      )
      val stored = meta(view)
      val data   = s"delta.`${stored.location}`"
      val key    = PublishedTable.backingClusterKeys(stored).head
      key should not be "_day"
      val bounds = sql(s"SELECT min(`$key`), max(`$key`) FROM $data GROUP BY input_file_name()")
        .collect()
        .map(r => r.getInt(0) -> r.getInt(1))
        .sortBy(_._1)
      bounds.length should be > 1
      bounds.sliding(2).foreach(pair => pair.head._2 should be <= pair.last._1)

      val version = mvDataVersion(view)
      sql("INSERT INTO pss_ordered_src SELECT CAST(id % 3 AS INT), id FROM range(10000,11000)")
      sql("INSERT INTO pss_ordered_src VALUES (NULL,1), (NULL,1)")
      refreshMv(view)
      mvDataVersion(view) shouldBe version + 1L
      sql(s"DESCRIBE HISTORY $data").select("operation").collect().map(_.getString(0)) should not contain "OPTIMIZE"
      val added = sql(s"SELECT `$key`, input_file_name() FROM $data WHERE n >= 10000")
        .collect()
        .groupBy(_.getString(1))
      added.values.foreach { file =>
        val days = file.map(_.getInt(0))
        days shouldBe days.sorted
      }
      assertMvCorrect(view, body)
      assertMvCorrect("pss_ordered_out", body)
      spark.conf.get(compact) shouldBe "true"
      spark.conf.get(WriteSizing.OptimizedWrite) shouldBe "true"
    }
  }

  it("sorts the rows a left-join MERGE emits and publishes its changes") {
    val view = "pss_merge_mv"
    sql("CREATE TABLE pss_merge_events (n BIGINT, d INT, k INT, bucket INT) USING DELTA")
    sql("CREATE TABLE pss_merge_dim (k INT, label STRING) USING DELTA")
    sql("INSERT INTO pss_merge_events SELECT id, CAST(id % 31 AS INT), CAST(id % 100 AS INT), 1 FROM range(10000)")
    val body = "SELECT f.n,f.d,f.k,f.bucket,r.label FROM pss_merge_events f LEFT JOIN pss_merge_dim r ON f.k=r.k"
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('openivm.publish.table'='pss_merge_out'," +
        s"'${MaterializedViewLifecycle.QueryHashKey}'='$hash','openivm.publish.clusterBy'='d') " +
        s"PARTITIONED BY (bucket) REFRESH POLICY INCREMENTAL STRICT AS $body"
    )
    val before = mvDataVersion(view)
    sql("INSERT INTO pss_merge_dim VALUES (2,'matched')")
    refresh(view) shouldBe "incremental_executed"
    steps(view, "left_join_slice_merge") shouldBe 1
    mvDataVersion(view) shouldBe before + 1L
    val data    = s"delta.`${mvDataLocation(view)}`"
    val changed = sql(s"SELECT d, input_file_name() FROM $data WHERE label = 'matched'").collect()
    changed.groupBy(_.getString(1)).values.foreach { file =>
      val days = file.map(_.getInt(0))
      days shouldBe days.sorted
    }
    assertMvCorrect(view, body)
    assertMvCorrect("pss_merge_out", body)
  }

  it("keeps every state kind incremental across receipt-only, insert, mutation and new-generation publications") {
    sql("CREATE TABLE pss_input (k STRING, a INT, b INT, v BIGINT) USING DELTA")
    sql("CREATE TABLE pss_entries (k STRING, label STRING) USING DELTA")
    sql("INSERT INTO pss_input VALUES ('a',1,3,10),('a',2,4,20),('b',1,2,30)")
    sql("INSERT INTO pss_entries VALUES ('a','one'),('b','two'),('c','three'),('d','four'),('e','five')")
    val publisher =
      "CREATE MATERIALIZED VIEW pss_publisher " +
        "TBLPROPERTIES ('openivm.publish.table'='pss_public','openivm.publish.replace'='true') " +
        "REFRESH POLICY INCREMENTAL STRICT AS SELECT k,a,b,v FROM pss_input"
    sql(publisher)
    sql("ALTER TABLE pss_public SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    val ranges = """
      |WITH marks AS (
      | SELECT k,a AS pos,1 AS sign FROM pss_public
      | UNION ALL SELECT k,b+1 AS pos,-1 AS sign FROM pss_public
      |), totals AS (
      | SELECT k,pos,SUM(sign) AS change FROM marks GROUP BY k,pos
      |), population AS (
      | SELECT k,COUNT(*) AS n FROM pss_entries GROUP BY k
      |)
      |SELECT t.k,t.pos,p.n,SUM(change) OVER (
      | PARTITION BY t.k ORDER BY t.pos,p.n ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
      |) AS active FROM totals t LEFT JOIN population p ON t.k <=> p.k
      |""".stripMargin
    val queries = Seq(
      "range" -> s"SELECT pos,SUM(n) AS listed,SUM(active) AS live,CURRENT_TIMESTAMP() AS as_of FROM ($ranges) r GROUP BY pos",
      "window" -> "SELECT k,a,b,v,ROW_NUMBER() OVER (PARTITION BY k ORDER BY a,b,v) AS rn FROM pss_public",
      "ranked" -> ("SELECT k,n,d,RANK() OVER (ORDER BY n DESC,k) AS ranking FROM " +
        "(SELECT k,COUNT(*) AS n,COUNT(DISTINCT v) AS d FROM pss_public GROUP BY k)"),
      "clocked"  -> "SELECT k,SUM(v) AS total,COUNT(*) AS n,CURRENT_TIMESTAMP() AS as_of FROM pss_public GROUP BY k",
      "distinct" -> "SELECT DISTINCT k FROM pss_public",
      "join"     -> "SELECT p.k,p.a,p.b,p.v,e.label FROM pss_public p LEFT JOIN pss_entries e ON p.k=e.k"
    )
    EvaluationClock.withFixedClock(start) {
      queries.foreach { case (kind, query) => create(s"pss_$kind", query) }
    }
    meta("pss_range").properties should contain key (RangeAggregateState.Property)
    def consume(tick: Long, changed: Boolean): Unit = {
      val at = start.plusSeconds(tick)
      queries.foreach { case (kind, query) =>
        withClue(s"$kind, publication $tick: ") {
          val outcome = EvaluationClock.withFixedClock(at)(refresh(s"pss_$kind"))
          if (changed) outcome shouldBe "incremental_executed"
          else Set("incremental_executed", "no_pending_deltas", "noop_fast_exit") should contain(outcome)
          assertMvCorrect(s"pss_$kind", query.replace("CURRENT_TIMESTAMP()", s"TIMESTAMP '$at'"))
        }
      }
      steps("pss_range", "range_input_groups_rebaseline") shouldBe 0
    }
    val publicLog = DeltaTableVersion.deltaLogOption(spark, "pss_public").get
    val original  = publicLog.update()
    refreshMv("pss_publisher")
    publicLog.update().version should be > original.version
    consume(1, changed = false)
    val applied      = steps("pss_range", "range_input_groups_apply")
    val beforeInsert = publicLog.update().version
    sql("INSERT INTO pss_input VALUES ('a',5,7,40),('c',1,2,50)")
    refreshMv("pss_publisher")
    val appended = publicLog.update()
    val schema   = spark.table("pss_public").schema
    val source = CdfCreateSnapshots.Source(
      "default.pss_public",
      publicLog.dataPath.toString,
      appended.metadata.id,
      appended.version,
      schema,
      tracked = true
    )
    val rangeInput = RangeAggregateState.Input(
      source,
      Vector(RangeAggregateState.Key(schema.fieldIndex("k")), RangeAggregateState.Key(schema.fieldIndex("a"))),
      Vector(
        RangeAggregateState.Key(schema.fieldIndex("k")),
        RangeAggregateState.Key(schema.fieldIndex("b"), plusOne = true)
      )
    )
    val inserted = rangeInput
      .changes(
        spark,
        CdfChangeBatch(source.name, beforeInsert, appended.version),
        Some(Set("k", "a", "b"))
      )
      .select("k", "a", "b", "_change_type")
    val expectedInserts = spark.sql(
      "SELECT * FROM VALUES ('a',5,7,'insert'),('c',1,2,'insert') AS t(k,a,b,kind)"
    )
    inserted.exceptAll(expectedInserts).count() shouldBe 0L
    expectedInserts.exceptAll(inserted).count() shouldBe 0L
    consume(2, changed = true)
    steps("pss_range", "range_input_groups_apply") shouldBe applied + 1
    sql("UPDATE pss_input SET a=0,v=11 WHERE k='a' AND a=1")
    sql("DELETE FROM pss_input WHERE k='b'")
    sql("INSERT INTO pss_input VALUES ('d',2,3,60)")
    refreshMv("pss_publisher")
    consume(3, changed = true)
    steps("pss_range", "range_input_groups_apply") shouldBe applied + 2
    val generation = publicLog.update().metadata.configuration("openivm.publication.generation")
    sql("DROP MATERIALIZED VIEW pss_publisher")
    sql(publisher)
    publicLog.update().metadata.id shouldBe original.metadata.id
    publicLog.update().metadata.configuration("openivm.publication.generation") should not be generation
    consume(4, changed = false)
    sql("INSERT INTO pss_input VALUES ('e',1,2,70)")
    refreshMv("pss_publisher")
    consume(5, changed = true)
  }

  it("pins the collected source cut when a later publication appends rows and changes its receipt") {
    val source = "pss_late_source"
    val view   = "pss_late_view"
    sql(s"CREATE TABLE $source (k STRING,v BIGINT) USING DELTA")
    sql(s"INSERT INTO $source VALUES ('a',10)")
    val query = s"SELECT k,SUM(v) AS total,CURRENT_TIMESTAMP() AS as_of FROM $source GROUP BY k"
    EvaluationClock.withFixedClock(start)(create(view, query))
    sql(s"INSERT INTO $source VALUES ('b',20)")
    val log       = DeltaTableVersion.deltaLogOption(spark, source).get
    val collected = log.update().version
    var fired     = false
    val at        = start.plusSeconds(1)
    val result = EvaluationClock.withFixedClock(at) {
      CommandConcurrencyInjection.withAfterRefreshCollect {
        if (!fired) {
          fired = true
          val txn = log.startTransaction(None, None)
          txn.updateMetadata(
            txn.metadata.copy(configuration =
              txn.metadata.configuration ++ Map(
                "openivm.publication.generation" -> "next-generation",
                "openivm.publication.commit"     -> (collected + 1).toString,
                "openivm.publication.refreshId"  -> "late-publication"
              )
            )
          )
          val rows = spark.sql("SELECT 'c' AS k,CAST(30 AS BIGINT) AS v")
          txn.commit(txn.writeFiles(rows), DeltaOperations.Write(SaveMode.Append))
        }
      }(refresh(view))
    }
    fired shouldBe true
    result shouldBe "incremental_executed"
    meta(view).changeWatermarks(s"default.$source") shouldBe ChangeWatermark.DeltaVersion(collected)
    assertMvCorrect(
      view,
      query
        .replace(source, s"$source VERSION AS OF $collected")
        .replace("CURRENT_TIMESTAMP()", s"TIMESTAMP '$at'")
    )
    EvaluationClock.withFixedClock(at)(refresh(view)) shouldBe "incremental_executed"
    assertMvCorrect(view, query.replace("CURRENT_TIMESTAMP()", s"TIMESTAMP '$at'"))
  }
}
