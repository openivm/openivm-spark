package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  DeltaCommitClassifier,
  DeltaCommitSummaries,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class MultiSourceTextCdfSpec extends IvmParitySpecBase("multi-source-text") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey           -> "false",
    FeatureGate.RuntimeEmptyDeltaSkipEnabledKey    -> "true",
    AppendOnlyProjection.EnabledKey                -> "true",
    AppendOnlyProjection.CdfUnionEnabledKey        -> "true",
    LeftJoinAffectedKeys.EnabledKey                -> "true",
    NestedLeftJoinAffectedKeys.PhysicalKeysEnabled -> "true"
  )

  private val hash   = "0123456789abcdef0123456789abcdef"
  private val props  = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')"
  private val strict = s"$props REFRESH POLICY INCREMENTAL STRICT"

  private def guarded(mv: String) =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def check(mv: String, query: String): Unit = {
    guarded(mv).getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(mv, query)
  }

  it("keeps both images of an unprojected text join key and leaves a later fact for the next cut") {
    val mv    = "mstx_inner"
    val query = "SELECT f.id, d.tag FROM mstx_items f JOIN mstx_tags d ON f.k=d.k"
    sql("CREATE TABLE mstx_items (id INT, k STRING) USING DELTA")
    sql("CREATE TABLE mstx_tags (tag INT, k STRING) USING DELTA")
    sql(
      "INSERT INTO mstx_items VALUES (1,CAST(X'80' AS STRING)),(1,CAST(X'80' AS STRING)),(2,CAST(X'EFBFBD' AS STRING)),(3,NULL)"
    )
    sql("INSERT INTO mstx_tags VALUES (4,CAST(X'80' AS STRING)),(5,CAST(X'EFBFBD' AS STRING)),(6,NULL)")
    sql(s"CREATE MATERIALIZED VIEW $mv $strict AS $query")
    sql("UPDATE mstx_tags SET k=CAST(X'EFBFBD' AS STRING) WHERE tag=4")
    CommandConcurrencyInjection
      .withAfterRefreshCollect {
        sql("INSERT INTO mstx_items VALUES (7,CAST(X'EFBFBD' AS STRING))").collect()
      }(guarded(mv))
      .getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(mv, query + " WHERE f.id <> 7")
    check(mv, query)
    sql("UPDATE mstx_items SET k=CAST(X'C3' AS STRING) WHERE id=1")
    sql("INSERT INTO mstx_tags VALUES (8,CAST(X'C3' AS STRING)),(8,CAST(X'C3' AS STRING))")
    check(mv, query)
    guarded(mv).getAs[String]("outcome") shouldBe "no_pending_deltas"
  }

  it("keeps the original key when retracting one copy from a joined group under AUTO") {
    val mv    = "mstx_counts"
    val query = "SELECT f.k, count(*) AS n FROM mstx_events f JOIN mstx_groups d ON f.g=d.g GROUP BY f.k"
    sql("CREATE TABLE mstx_events (k STRING, id INT, g INT) USING DELTA")
    sql("CREATE TABLE mstx_groups (g INT) USING DELTA")
    sql("INSERT INTO mstx_events SELECT CAST(X'80FF' AS STRING), CAST(id AS INT), 1 FROM range(3)")
    sql("INSERT INTO mstx_events VALUES (CAST(X'EFBFBDEFBFBD' AS STRING), 4, 1),(NULL,5,1)")
    sql("INSERT INTO mstx_groups VALUES (1)")
    sql(s"CREATE MATERIALIZED VIEW $mv $props AS $query")
    sql("DELETE FROM mstx_events WHERE id=0")
    check(mv, query)
    sql("INSERT INTO mstx_groups VALUES (1)")
    sql("UPDATE mstx_events SET k=CAST(X'C3' AS STRING) WHERE id=4")
    check(mv, query)
  }

  it("preserves duplicate and NULL rows across two appending and retracting UNION ALL arms") {
    val mv    = "mstx_bag"
    val query = "SELECT k FROM mstx_a UNION ALL SELECT k FROM mstx_b"
    for (src <- Seq("mstx_a", "mstx_b"))
      sql(s"CREATE TABLE $src (k STRING, id INT) USING DELTA")
    sql(s"CREATE MATERIALIZED VIEW $mv $strict AS $query")
    sql("INSERT INTO mstx_a VALUES (CAST(X'80' AS STRING),1),(CAST(X'80' AS STRING),2),(NULL,3)")
    sql("INSERT INTO mstx_b VALUES (CAST(X'EFBFBD' AS STRING),4),(CAST(X'C3' AS STRING),5),(NULL,6)")
    guarded(mv).getAs[String]("reason") shouldBe "direct_cdf_union_append"
    assertMvCorrect(mv, query)
    sql("DELETE FROM mstx_a WHERE id=1")
    sql("UPDATE mstx_b SET k=CAST(X'80' AS STRING) WHERE id=5")
    check(mv, query)
    sql("DELETE FROM mstx_b WHERE id IN (4,6)")
    check(mv, query)
  }

  it("applies both the direct fact and the managed LEFT lookup by their original bytes") {
    val mv    = "mstx_left"
    val query = "SELECT f.id,f.k,d.label FROM mstx_fact f LEFT JOIN mstx_dim d ON f.k=d.k"
    sql("CREATE TABLE mstx_fact (id INT, k STRING) USING DELTA")
    sql("CREATE TABLE mstx_labels (k STRING, label STRING) USING DELTA")
    sql(
      "INSERT INTO mstx_fact VALUES (1,CAST(X'80' AS STRING)),(1,CAST(X'80' AS STRING)),(2,NULL),(3,CAST(X'EFBFBD' AS STRING))"
    )
    sql("INSERT INTO mstx_labels VALUES (CAST(X'EFBFBD' AS STRING),'other'),(NULL,'ignored')")
    sql(s"CREATE MATERIALIZED VIEW mstx_dim $strict AS SELECT * FROM mstx_labels")
    sql(s"CREATE MATERIALIZED VIEW $mv $strict AS $query")
    sql("INSERT INTO mstx_labels SELECT CAST(X'80' AS STRING), CAST(X'C3' AS STRING) FROM range(2)")
    refreshMv("mstx_dim")
    sql("INSERT INTO mstx_fact VALUES (4,CAST(X'FF' AS STRING))")
    guarded(mv).getAs[String]("reason") shouldBe "left_join_typed_keyed_replace"
    assertMvCorrect(mv, query)
    sql("DELETE FROM mstx_labels WHERE hex(k)='80'")
    refreshMv("mstx_dim")
    check(mv, query)
    sql("DELETE FROM mstx_fact WHERE id=4")
    check(mv, query)
  }

  it("charges every copy of a byte-exact lookup feed and rejects an unmeasured sibling") {
    val src = "mstx_lookup_feed"
    sql(s"CREATE TABLE $src (k STRING, id INT) USING DELTA")
    val start = DeltaTableVersion.requireLatest(spark, src) + 1L
    sql(s"INSERT INTO $src VALUES (CAST(X'80' AS STRING),1),(CAST(X'EFBFBD' AS STRING),2),(NULL,3)")
    sql(s"UPDATE $src SET k=CAST(X'C3' AS STRING) WHERE id=1")
    sql(s"DELETE FROM $src")
    val end = DeltaTableVersion.requireSnapshot(spark, src)
    val bytes =
      DeltaCommitSummaries.range(end.deltaLog, end.metadata.id, start, end.version).map(_._2.changeFeedBytes.get).sum
    val keys =
      CDCReader.changesToBatchDF(end.deltaLog, start, end.version, spark, readSchemaSnapshot = Some(end)).select("k")
    val cost = "spark.sql.files.openCostInBytes"
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.shuffle.partitions" -> "4", cost -> bytes.toString)) {
      val packed   = CompactCdfWrite.forLookupKeys(keys).getOrElse(fail(s"Expected the full $bytes-byte feed to fit"))
      val expected = sql("SELECT k FROM VALUES ('80'), ('EFBFBD'), ('C3'), (NULL) AS input(k) CROSS JOIN range(2)")
      val actual   = packed.selectExpr("hex(k) AS k")
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
      CompactCdfWrite.forLookupKeys(keys.union(keys)) shouldBe None
      val extra = spark.createDataFrame(spark.sparkContext.parallelize(Seq(Row("more"))), keys.schema)
      CompactCdfWrite.forLookupKeys(keys.union(extra)) shouldBe None
      spark.conf.set(cost, (bytes - 1L).toString)
      CompactCdfWrite.forLookupKeys(keys) shouldBe None
    }
  }

  it("checks the entire historical cut even if only a quiet peer's cursor changed") {
    val mv    = "mstx_old"
    val query = "SELECT k FROM mstx_hot UNION ALL SELECT k FROM mstx_cold"
    sql("CREATE TABLE mstx_hot (k STRING) USING DELTA")
    sql("CREATE TABLE mstx_cold (k STRING) USING DELTA")
    sql("INSERT INTO mstx_cold VALUES (CAST(X'EFBFBD' AS STRING))")
    sql(s"CREATE MATERIALIZED VIEW $mv $strict AS $query")
    val peer = "default.mstx_cold"
    def consumePeer(): Unit =
      CdfWatermarkCatalog.put(spark, mv, peer, DeltaCommitClassifier.latestVersion(spark, peer))

    // An unmarked historical skip is safe when the complete bag at the earlier cut agrees.
    sql("INSERT INTO mstx_cold VALUES ('transient')")
    sql("DELETE FROM mstx_cold WHERE k='transient'")
    consumePeer()
    sql("INSERT INTO mstx_hot VALUES ('one')")
    check(mv, query)
    def meta     = MvCatalog.lookupStored(spark, TableIdentifier(mv)).get
    def progress = (meta, mvDataVersion(mv), CdfWatermarkCatalog.getAll(spark, mv, meta.sourceTables))
    // A legacy decoder treated these different images as net zero and moved just the secondary cursor.
    sql("UPDATE mstx_cold SET k=CAST(X'80' AS STRING)")
    consumePeer()
    val before = progress
    sql("INSERT INTO mstx_hot VALUES ('two')")
    intercept[AnalysisException](guarded(mv)).getMessage should include("historical CDF text cut")
    progress shouldBe before
    assertMvCorrect(mv, "SELECT 'one' AS k UNION ALL SELECT CAST(X'EFBFBD' AS STRING)")
  }
}
