package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A view of MAX_BY per key over inputs that skip change commits writes the keys each refresh's appends reach to its
  * summary as a delta, rather than every key again (#529).
  */
class AppendStateSummaryDeltaSpec extends IvmParitySpecBase("append-state-summary-delta") with CdfMode {
  override protected def sparkMaster: String = "local[2]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                   -> "true",
    FeatureGate.StateSyncAsyncEnabledKey            -> "false",
    FeatureGate.DeltaAutoCompactKey                 -> "false",
    FeatureGate.AppendStateSummariesEnabledKey      -> "true",
    "spark.databricks.delta.history.metricsEnabled" -> "true",
    "spark.sql.files.maxPartitionBytes"             -> "1024",
    "spark.sql.files.openCostInBytes"               -> "1024",
    "spark.sql.session.timeZone"                    -> "UTC"
  )

  private val json    = new ObjectMapper()
  private val hash    = "6c1e3a5f7b9d1f3b5d7f9b1d3f5b7d9f"
  private val options = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
  private val events  = "(id BIGINT, k STRING, v STRING, seq BIGINT)"

  private def create(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()

  private def refresh(view: String): JsonNode = {
    val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
  }

  private def appendState(evidence: JsonNode): String = {
    val node = evidence.path("append_state")
    if (node.isMissingNode) "absent"
    else if (node.path("applied").asBoolean(false)) node.path("shape").asText()
    else s"kept:${node.path("reason").asText()}"
  }

  /** How the refresh brought and wrote each summary, in order: its outcome, then `delta:<rows>@<depth>`, `compacted`,
    * or `whole` for a summary it did not write as a delta.
    */
  private def summaries(evidence: JsonNode): Seq[String] = {
    val reads = evidence.path("maintained_reads")
    (0 until reads.size()).map(reads.get).map { read =>
      val reason = read.path("reason")
      val how =
        if (read.has("delta_rows")) s"delta:${read.get("delta_rows").asLong()}@${read.get("delta_depth").asLong()}"
        else if (read.has("compacted")) "compacted"
        else "whole"
      read.get("outcome").asText() + (if (reason.isTextual) s":${reason.asText()}" else "") + s" $how"
    }
  }

  /** The generations of the summaries `view` keeps, oldest first: `v` for a whole summary or `d` for a delta, and its
    * rows and written bytes.
    */
  private def held(view: String): Seq[(Char, Long, Long)] = {
    val location = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.location
    val root     = MaintainedReads.rootOf(spark, location)
    val fs       = root.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(root)) Nil
    else
      fs.listStatus(root)
        .toSeq
        .filter(_.isDirectory)
        .flatMap(folder => fs.listStatus(folder.getPath).toSeq.filter(_.isDirectory).map(_.getPath))
        .sortBy(_.getName.substring(1, 21))
        .map { path =>
          val bytes = MaintainedReads.firstCommit(spark, path).get.operationMetrics.get("numOutputBytes").toLong
          (path.getName.head, spark.read.format("delta").load(path.toString).count(), bytes)
        }
  }

  private def latest(source: String): String =
    s"SELECT k, MAX_BY(v, STRUCT(seq, id, v)) AS newest, COUNT(*) AS n FROM $source GROUP BY k"

  private def append(table: String, from: Long, until: Long, key: String): Unit =
    sql(s"INSERT INTO $table SELECT id, $key, concat('v', CAST(id AS STRING)), id FROM range($from, $until)").collect()

  it("writes only the keys each refresh's appends reach to its summary") {
    sql(s"CREATE TABLE apsd_events $events USING DELTA")
    append("apsd_events", 0L, 1200L, "concat('k', CAST(id % 400 AS STRING))")
    create("apsd_latest", latest(s"apsd_events $options"))
    create("apsd_whole", latest(s"apsd_events $options"))
    def whole(): Unit = {
      spark.conf.set(FeatureGate.MaintainedDeltasEnabledKey, "false")
      try refresh("apsd_whole")
      finally spark.conf.unset(FeatureGate.MaintainedDeltasEnabledKey)
      assertMvCorrect("apsd_whole", latest("apsd_events"))
    }
    append("apsd_events", 1200L, 1210L, "concat('k', CAST(id % 5 AS STRING))")
    val first = refresh("apsd_latest")
    appendState(first) shouldBe "summarized"
    summaries(first) shouldBe Seq("rebuilt:no_state whole")
    assertMvCorrect("apsd_latest", latest("apsd_events"))
    whole()
    // Later events of three known keys.
    append("apsd_events", 1210L, 1216L, "concat('k', CAST(10 + id % 3 AS STRING))")
    val second = refresh("apsd_latest")
    appendState(second) shouldBe "summarized"
    summaries(second) shouldBe Seq("updated delta:3@1")
    assertMvCorrect("apsd_latest", latest("apsd_events"))
    whole()
    val sparse = held("apsd_latest").last
    val full   = held("apsd_whole").last
    sparse._2 shouldBe 3L
    full._2 shouldBe 400L
    sparse._3 should be < full._3
    // An event of a known key and one of a new key.
    append("apsd_events", 1216L, 1218L, "CASE WHEN id = 1216 THEN 'k20' ELSE 'k400' END")
    summaries(refresh("apsd_latest")) shouldBe Seq("updated delta:2@2")
    assertMvCorrect("apsd_latest", latest("apsd_events"))
    whole()
    held("apsd_latest").map { case (kind, rows, _) => kind -> rows } shouldBe
      Seq('v' -> 400L, 'd' -> 3L, 'd' -> 2L)
    held("apsd_latest").last._3 should be < held("apsd_whole").last._3
  }

  it("adds to the deltas an earlier driver wrote") {
    val catalog = extraSparkConf ++ Map(
      "spark.sql.catalogImplementation"             -> "hive",
      "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
    )
    try {
      restartSpark(catalog)
      sql(s"CREATE TABLE apsd_restart $events USING DELTA")
      append("apsd_restart", 0L, 300L, "concat('k', CAST(id % 60 AS STRING))")
      create("apsd_restart_mv", latest(s"apsd_restart $options"))
      append("apsd_restart", 300L, 310L, "concat('k', CAST(id % 60 AS STRING))")
      summaries(refresh("apsd_restart_mv")) shouldBe Seq("rebuilt:no_state whole")
      append("apsd_restart", 310L, 312L, "'k1'")
      summaries(refresh("apsd_restart_mv")) shouldBe Seq("updated delta:1@1")
      restartSpark(catalog)
      append("apsd_restart", 312L, 314L, "'k2'")
      val after = refresh("apsd_restart_mv")
      appendState(after) shouldBe "summarized"
      summaries(after) shouldBe Seq("updated delta:1@2")
      assertMvCorrect("apsd_restart_mv", latest("apsd_restart"))
    } finally restartSpark(extraSparkConf)
  }

  it("keeps the previous chain during a switch to whole writes and then reclaims it") {
    sql(s"CREATE TABLE apsd_switch $events USING DELTA")
    append("apsd_switch", 0L, 120L, "concat('k', CAST(id % 40 AS STRING))")
    create("apsd_switch_mv", latest(s"apsd_switch $options"))
    append("apsd_switch", 120L, 121L, "'k1'")
    summaries(refresh("apsd_switch_mv")) shouldBe Seq("rebuilt:no_state whole")
    append("apsd_switch", 121L, 122L, "'k2'")
    summaries(refresh("apsd_switch_mv")) shouldBe Seq("updated delta:1@1")
    append("apsd_switch", 122L, 123L, "'k3'")
    summaries(refresh("apsd_switch_mv")) shouldBe Seq("updated delta:1@2")

    spark.conf.set("spark.sql.files.maxPartitionBytes", "128m")
    try {
      append("apsd_switch", 123L, 124L, "'k4'")
      summaries(refresh("apsd_switch_mv")) shouldBe Seq("updated whole")
      held("apsd_switch_mv").map(_._1) shouldBe Seq('v', 'd', 'd', 'v')
      assertMvCorrect("apsd_switch_mv", latest("apsd_switch"))

      append("apsd_switch", 124L, 125L, "'k5'")
      summaries(refresh("apsd_switch_mv")) shouldBe Seq("updated whole")
      held("apsd_switch_mv").map(_._1) shouldBe Seq('v', 'v')
      assertMvCorrect("apsd_switch_mv", latest("apsd_switch"))
    } finally spark.conf.set("spark.sql.files.maxPartitionBytes", "1024")
  }

  it("keeps small summaries whole and honors session overrides ahead of SparkConf") {
    val off = extraSparkConf + (FeatureGate.MaintainedDeltasEnabledKey -> "FaLsE")
    try {
      restartSpark(off)
      sql(s"CREATE TABLE apsd_policy $events USING DELTA")
      append("apsd_policy", 0L, 120L, "concat('k', CAST(id % 40 AS STRING))")
      create("apsd_policy_mv", latest(s"apsd_policy $options"))
      append("apsd_policy", 120L, 121L, "'k1'")
      summaries(refresh("apsd_policy_mv")) shouldBe Seq("rebuilt:no_state whole")
      // Large by the fixture's file budgets, but explicitly disabled in SparkConf.
      spark.conf.unset(FeatureGate.MaintainedDeltasEnabledKey)
      append("apsd_policy", 121L, 122L, "'k2'")
      summaries(refresh("apsd_policy_mv")) shouldBe Seq("updated whole")
      assertMvCorrect("apsd_policy_mv", latest("apsd_policy"))
      // Explicit on wins over SparkConf and small-summary admission alike.
      spark.conf.set("spark.sql.files.maxPartitionBytes", "128m")
      spark.conf.set(FeatureGate.MaintainedDeltasEnabledKey, "TrUe")
      append("apsd_policy", 122L, 123L, "'k3'")
      summaries(refresh("apsd_policy_mv")) shouldBe Seq("updated delta:1@1")
      assertMvCorrect("apsd_policy_mv", latest("apsd_policy"))
    } finally restartSpark(extraSparkConf)

    sql(s"CREATE TABLE apsd_small $events USING DELTA")
    append("apsd_small", 0L, 120L, "concat('k', CAST(id % 40 AS STRING))")
    create("apsd_small_mv", latest(s"apsd_small $options"))
    spark.conf.set("spark.sql.files.maxPartitionBytes", "128m")
    try {
      append("apsd_small", 120L, 121L, "'k1'")
      summaries(refresh("apsd_small_mv")) shouldBe Seq("rebuilt:no_state whole")
      append("apsd_small", 121L, 122L, "'k2'")
      summaries(refresh("apsd_small_mv")) shouldBe Seq("updated whole")
      assertMvCorrect("apsd_small_mv", latest("apsd_small"))
    } finally spark.conf.set("spark.sql.files.maxPartitionBytes", "1024")
    append("apsd_small", 122L, 123L, "'k3'")
    summaries(refresh("apsd_small_mv")) shouldBe Seq("updated delta:1@1")
    assertMvCorrect("apsd_small_mv", latest("apsd_small"))
  }

  it("keeps whole writes when size metadata is unavailable, then admits a measured base") {
    def discardCachedChecksums(): Unit = {
      val location =
        MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("apsd_unmeasured_mv")).get.location
      val root = MaintainedReads.rootOf(spark, location)
      val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
      fs.listStatus(root).foreach { folder =>
        MaintainedReads.list(fs, folder.getPath).foreach(g => DeltaLog.invalidateCache(spark, g.path))
      }
    }
    spark.conf.set("spark.databricks.delta.history.metricsEnabled", "false")
    spark.conf.set("spark.databricks.delta.writeChecksumFile.enabled", "false")
    try {
      sql(s"CREATE TABLE apsd_unmeasured $events USING DELTA")
      append("apsd_unmeasured", 0L, 120L, "concat('k', CAST(id % 40 AS STRING))")
      create("apsd_unmeasured_mv", latest(s"apsd_unmeasured $options"))
      append("apsd_unmeasured", 120L, 121L, "'k1'")
      summaries(refresh("apsd_unmeasured_mv")) shouldBe Seq("rebuilt:no_state whole")
      // Delta 4 can retain an in-memory checksum even when writing checksum files is disabled.
      discardCachedChecksums()
      append("apsd_unmeasured", 121L, 122L, "'k2'")
      summaries(refresh("apsd_unmeasured_mv")) shouldBe Seq("updated whole")
      assertMvCorrect("apsd_unmeasured_mv", latest("apsd_unmeasured"))
      discardCachedChecksums()
      spark.conf.set("spark.databricks.delta.history.metricsEnabled", "true")
      append("apsd_unmeasured", 122L, 123L, "'k3'")
      summaries(refresh("apsd_unmeasured_mv")) shouldBe Seq("updated whole")
      append("apsd_unmeasured", 123L, 124L, "'k4'")
      summaries(refresh("apsd_unmeasured_mv")) shouldBe Seq("updated delta:1@1")
      assertMvCorrect("apsd_unmeasured_mv", latest("apsd_unmeasured"))
    } finally {
      spark.conf.set("spark.databricks.delta.history.metricsEnabled", "true")
      spark.conf.unset("spark.databricks.delta.writeChecksumFile.enabled")
    }
  }
}
