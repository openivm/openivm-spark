package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  BatchVerdict,
  DeltaCommitClassifier,
  FullRefreshInputWitness,
  MvCatalog,
  SqlSettingsDigestInput
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class FullRefreshInputWitnessSpec extends IvmParitySpecBase("full-refresh-input-witness") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map("spark.openivm.refresh.fullInputWitness.enabled" -> "true")

  it("publishes the versions actually used by an AUTO clock projection in its Delta commit") {
    val ddl = spark.newSession()
    // Load the ALTER command's SQL configuration defaults before hashing the first snapshot.
    ddl.sql("CREATE TABLE witness_ddl_warmup (unused INT) USING DELTA").collect()
    ddl.sql("ALTER TABLE default.witness_ddl_warmup ADD COLUMNS (added INT)").collect()
    sql("CREATE TABLE witness_left (k INT, v INT) USING DELTA")
    sql("CREATE TABLE witness_right (k INT, v INT) USING DELTA")
    sql("INSERT INTO witness_left VALUES (1, 5), (1, 5)")
    sql("INSERT INTO witness_right VALUES (2, 9)")
    val query = """WITH u AS (
                  | SELECT k, v, CURRENT_TIMESTAMP() AS observed FROM witness_left
                  | UNION ALL
                  | SELECT k, v, CAST(NULL AS TIMESTAMP) AS observed FROM witness_right
                  |) SELECT * FROM u""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW witness_mv CLUSTER BY (k) REFRESH POLICY AUTO AS $query")
    val path  = mvDataLocation("witness_mv")
    val log   = DeltaLog.forTable(spark, new Path(path))
    val start = mvDataVersion("witness_mv")
    start shouldBe 0L
    val initial = FullRefreshInputWitness.at(log, start).get
    initial.sources.map(s => s.name.split('.').last -> s.version).toMap shouldBe
      Map("witness_left" -> 1L, "witness_right" -> 1L)

    sql("UPDATE witness_left SET v = 7 WHERE k = 1")
    refreshMv("witness_mv")
    val current = mvDataVersion("witness_mv")
    current shouldBe 1L
    val refreshed = FullRefreshInputWitness.at(log, current).get
    refreshed.queryDigest shouldBe initial.queryDigest
    refreshed.settings shouldBe initial.settings
    refreshed.sources.map(s => s.name.split('.').last -> s.version).toMap shouldBe
      Map("witness_left" -> 2L, "witness_right" -> 1L)
    refreshed.sources.map(_.tableId) shouldBe initial.sources.map(_.tableId)
    DeltaCommitClassifier.classify(spark, path, start) shouldBe BatchVerdict.Mutating
    sql("SELECT k, v FROM witness_mv ORDER BY k, v").collect().map(row => row.getInt(0) -> row.getInt(1)).toSeq shouldBe
      Seq(1 -> 7, 1 -> 7, 2 -> 9)
    sql("SELECT DISTINCT k, observed IS NULL FROM witness_mv ORDER BY k").collect().map(_.getBoolean(1)).toSeq shouldBe
      Seq(false, true)
    FullRefreshInputWitness.at(log, start) shouldBe Some(initial)
    FullRefreshInputWitness.at(log, current + 1L) shouldBe None

    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("witness_mv")).get
    sql("INSERT INTO witness_left VALUES (3, 10)")
    def sourceChanges(columns: Seq[String]) =
      ProjectedFullRefreshChanges.read(spark, log, meta.querySql, meta.sourceTables, start, current, columns).toOption
    val weights = sourceChanges(Seq("k", "v")).get
      .collect()
      .toSeq
      .groupBy(row => row.getInt(0) -> row.getInt(1))
      .map { case (key, rows) => key -> rows.map(_.getLong(2)).sum }
    weights shouldBe Map((1 -> 5) -> -2L, (1 -> 7) -> 2L)
    sourceChanges(Seq("k", "observed")) shouldBe None
    ProjectedFullRefreshChanges.read(
      spark,
      log,
      meta.querySql,
      meta.sourceTables,
      start,
      current,
      Seq("k"),
      maxScanBytes = 0L
    ) shouldBe Left("cdf_exceeds_snapshot")
    // The right input did not change between the witnessed endpoints, but
    // replay still resolves the current catalog and may bind a different schema.
    val beforeDdl = SqlSettingsDigestInput(spark)
    ddl.sql("ALTER TABLE default.witness_right ADD COLUMNS (added INT)").collect()
    val afterDdl = SqlSettingsDigestInput(spark)
    withClue(
      s"Changed SQL settings: ${(beforeDdl.keySet ++ afterDdl.keySet).filter(k => beforeDdl.get(k) != afterDdl.get(k))}"
    ) {
      ProjectedFullRefreshChanges.read(
        spark,
        log,
        meta.querySql,
        meta.sourceTables,
        start,
        current,
        Seq("k")
      ) shouldBe Left("source_schema")
    }
    ProjectedFullRefreshChanges.read(
      spark,
      log,
      meta.querySql,
      meta.sourceTables,
      start,
      current + 1L,
      Seq("k")
    ) shouldBe Left("current_witness")

    sql("SELECT 51 AS k, 19 AS v, CURRENT_TIMESTAMP() AS observed").write
      .format("delta")
      .mode("append")
      .option("userMetadata", refreshed.commitTag)
      .save(path)
    FullRefreshInputWitness.at(log, mvDataVersion("witness_mv")) shouldBe None
    sql("SELECT 51 AS k, 21 AS v, CURRENT_TIMESTAMP() AS observed").write
      .format("delta")
      .mode("overwrite")
      .option("replaceWhere", "k = 51")
      .option("userMetadata", refreshed.commitTag)
      .save(path)
    FullRefreshInputWitness.at(log, mvDataVersion("witness_mv")) shouldBe None
  }

  it("keeps the original full refresh protocol when the query's clock can filter rows") {
    sql("CREATE TABLE witness_filtered (k INT, cutoff TIMESTAMP) USING DELTA")
    sql("INSERT INTO witness_filtered VALUES (1, TIMESTAMP '2000-01-01')")
    val body = """SELECT k, CURRENT_TIMESTAMP() AS observed FROM witness_filtered WHERE cutoff < CURRENT_TIMESTAMP()
                 |UNION ALL SELECT k, CAST(NULL AS TIMESTAMP) AS observed FROM witness_filtered""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW witness_filter_mv REFRESH POLICY FULL AS $body")
    val log = DeltaLog.forTable(spark, new Path(mvDataLocation("witness_filter_mv")))
    // CREATE records the exact source vector. The clock-dependent filter still
    // blocks replay and the ordinary REFRESH therefore emits no witness.
    FullRefreshInputWitness.at(log, mvDataVersion("witness_filter_mv")).nonEmpty shouldBe true
    sql("INSERT INTO witness_filtered VALUES (2, TIMESTAMP '2000-01-01')")
    refreshMv("witness_filter_mv")
    FullRefreshInputWitness.at(log, mvDataVersion("witness_filter_mv")) shouldBe None
    sql("SELECT COUNT(*) FROM witness_filter_mv").head().getLong(0) shouldBe 4L
  }

  it("reuses a witness through compaction and stops at an unwitnessed metadata change") {
    sql("CREATE TABLE witness_compact_source (k INT) USING DELTA")
    sql("INSERT INTO witness_compact_source VALUES (1), (2)")
    sql("""CREATE MATERIALIZED VIEW witness_compact_mv REFRESH POLICY AUTO AS
          |SELECT k, CURRENT_TIMESTAMP() AS observed FROM witness_compact_source
          |UNION ALL SELECT k, CAST(NULL AS TIMESTAMP) FROM witness_compact_source""".stripMargin)
    val path     = mvDataLocation("witness_compact_mv")
    val log      = DeltaLog.forTable(spark, new Path(path))
    val atCreate = FullRefreshInputWitness.at(log, mvDataVersion("witness_compact_mv"))
    atCreate.nonEmpty shouldBe true
    spark.sql(s"OPTIMIZE delta.`$path`")
    val compacted = mvDataVersion("witness_compact_mv")
    compacted shouldBe 1L
    FullRefreshInputWitness.at(log, compacted) shouldBe atCreate
    spark.sql(s"ALTER TABLE delta.`$path` ADD COLUMNS (unused STRING)")
    FullRefreshInputWitness.at(log, mvDataVersion("witness_compact_mv")) shouldBe None
  }
}
