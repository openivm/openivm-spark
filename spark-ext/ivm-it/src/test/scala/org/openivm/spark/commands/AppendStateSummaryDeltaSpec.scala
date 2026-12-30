package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A view of MAX_BY per key over inputs that skip change commits writes the keys each refresh's appends reach to its
  * summary as a delta, rather than every key again (#529).
  */
class AppendStateSummaryDeltaSpec extends IvmParitySpecBase("append-state-summary-delta") with CdfMode {
  override protected def sparkMaster: String = "local[2]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey              -> "true",
    FeatureGate.StateSyncAsyncEnabledKey       -> "false",
    FeatureGate.DeltaAutoCompactKey            -> "false",
    FeatureGate.AppendStateSummariesEnabledKey -> "true",
    FeatureGate.MaintainedDeltasEnabledKey     -> "true",
    "spark.sql.session.timeZone"               -> "UTC"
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
    * rows.
    */
  private def held(view: String): Seq[(Char, Long)] = {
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
        .map(path => path.getName.head -> spark.read.format("delta").load(path.toString).count())
  }

  private def latest(source: String): String =
    s"SELECT k, MAX_BY(v, STRUCT(seq, id, v)) AS newest, COUNT(*) AS n FROM $source GROUP BY k"

  private def append(table: String, from: Long, until: Long, key: String): Unit =
    sql(s"INSERT INTO $table SELECT id, $key, concat('v', CAST(id AS STRING)), id FROM range($from, $until)").collect()

  it("writes only the keys each refresh's appends reach to its summary") {
    sql(s"CREATE TABLE apsd_events $events USING DELTA")
    append("apsd_events", 0L, 1200L, "concat('k', CAST(id % 400 AS STRING))")
    create("apsd_latest", latest(s"apsd_events $options"))
    append("apsd_events", 1200L, 1210L, "concat('k', CAST(id % 5 AS STRING))")
    val first = refresh("apsd_latest")
    appendState(first) shouldBe "summarized"
    summaries(first) shouldBe Seq("rebuilt:no_state whole")
    assertMvCorrect("apsd_latest", latest("apsd_events"))
    // Later events of three known keys.
    append("apsd_events", 1210L, 1216L, "concat('k', CAST(10 + id % 3 AS STRING))")
    val second = refresh("apsd_latest")
    appendState(second) shouldBe "summarized"
    summaries(second) shouldBe Seq("updated delta:3@1")
    assertMvCorrect("apsd_latest", latest("apsd_events"))
    // An event of a known key and one of a new key.
    append("apsd_events", 1216L, 1218L, "CASE WHEN id = 1216 THEN 'k20' ELSE 'k400' END")
    summaries(refresh("apsd_latest")) shouldBe Seq("updated delta:2@2")
    assertMvCorrect("apsd_latest", latest("apsd_events"))
    held("apsd_latest") shouldBe Seq('v' -> 400L, 'd' -> 3L, 'd' -> 2L)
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
}
