package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.common.rocksdb.StrictRefreshLagSpecBase

/** A refresh that keeps a view over skip-listed inputs as its state (#522), then loses its state publication. An
  * application that still ends gracefully publishes the refresh's state at its end. After its driver dies instead, the
  * next application publishes the refresh as it wrote it, or restores the view and replays the refresh. Either way each
  * appended row counts once, and the view keeps the rows a skipped DELETE removed.
  */
class AppendStateRecoverySpec extends StrictRefreshLagSpecBase("append-state-recovery") {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ Map(
      FeatureGate.ProfileRefreshKey                        -> "true",
      FeatureGate.DeltaAutoCompactKey                      -> "false",
      FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "asr_landing",
      FeatureGate.AppendStateSummariesEnabledKey           -> "true",
      "spark.sql.session.timeZone"                         -> "UTC"
    )

  private val json = new ObjectMapper()
  private val hash = "3c5e7a9b1d2f4a6c8e0b2d4f6a8c0e1d"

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

  private def grouped(src: String): String =
    s"SELECT k, COUNT(*) AS n, SUM(v) AS total, MAX(seq) AS last FROM $src GROUP BY k"

  private def ranked(src: String): String =
    "SELECT k, seq, v FROM (SELECT k, seq, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY seq DESC, v DESC) AS rn " +
      s"FROM $src) WHERE rn = 1"

  private def summarized(src: String): String =
    s"SELECT k, MAX_BY(v, STRUCT(seq, v)) AS latest, COUNT(*) AS n FROM $src GROUP BY k"

  /** An input of the skip-listed database, a ledger of its accepted rows, and a view of `shape` over the input. */
  private final class Feed(p: String, shape: String => String) {
    val input  = s"asr_landing.${p}_ev"
    val ledger = s"${p}_ledger"
    val view   = s"${p}_mv"

    def seed(rows: String): Unit = {
      spark.sql("CREATE DATABASE IF NOT EXISTS asr_landing")
      Seq(input, ledger).foreach(t => sql(s"CREATE TABLE $t (k STRING, seq INT, v INT) USING DELTA"))
      append(rows)
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS ${shape(input)}"
      ).collect()
    }

    def append(rows: String): Unit = Seq(input, ledger).foreach(t => sql(s"INSERT INTO $t VALUES $rows").collect())

    def check(): Unit = assertMvCorrect(view, shape(ledger))

    /** The view's table at its latest version, which a refresh that lost its publication wrote, holds the accepted
      * rows' result.
      */
    def written(): Unit = {
      val expected = spark.sql(shape(ledger))
      val stored   = spark.read.format("delta").load(meta(view).location)
      val rows     = stored.select(expected.columns.toSeq.map(c => stored.col(s"`$c`")): _*)
      rows.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(rows).count() shouldBe 0L
    }
  }

  /** Refreshes `feed` once from its state as `kept`, then loses the publication of a second such refresh, whose
    * interval also holds a skipped DELETE. Returns the version the view recorded before it.
    */
  private def lose(feed: Feed, kept: String): Long = {
    feed.seed("('a', 1, 10), ('a', 2, 20), ('b', 1, 5)")
    feed.append("('a', 3, 1), ('c', 1, 7)")
    appendState(refresh(feed.view)) shouldBe kept
    feed.check()
    val recorded = meta(feed.view).lastVersion
    // A new winner for a and a later row of b, an earlier row of b, and a new key d.
    feed.append("('a', 4, 2), ('b', 2, 3), ('b', 0, 9), ('d', 1, 4)")
    sql(s"DELETE FROM ${feed.input} WHERE k = 'c'").collect()
    losePublication(feed.view)
    // The lost refresh merged the appended rows into the stored ones, as one that published would have.
    commits(feed.view, recorded).map(_._1).headOption shouldBe Some("MERGE")
    feed.written()
    recorded
  }

  /** After the next application's refresh, every accepted row counts once, and the view keeps its rows as its state. */
  private def recovered(feed: Feed, kept: String, recorded: Long): Unit = {
    meta(feed.view).lastVersion shouldBe recorded
    feed.append("('a', 5, 3), ('e', 1, 1)")
    refreshMv(feed.view)
    feed.check()
    meta(feed.view).lastVersion shouldBe mvDataVersion(feed.view)
    feed.append("('b', 3, 6), ('f', 1, 2)")
    appendState(refresh(feed.view)) shouldBe kept
    feed.check()
  }

  it("recovers a lost refresh that added appended rows to stored groups, counting each row once") {
    val feed     = new Feed("asrg", grouped)
    val recorded = lose(feed, "grouped")
    crashStart()
    recovered(feed, "grouped", recorded)
  }

  it("recovers a lost refresh that replaced a stored winner, keeping the winner a skipped DELETE removed") {
    val feed     = new Feed("asrr", ranked)
    val recorded = lose(feed, "ranked")
    crashStart()
    recovered(feed, "ranked", recorded)
  }

  it("replays an ordinary rank append after losing its target publication") {
    val input = "asro_ev"
    val view  = "asro_mv"
    sql(s"CREATE TABLE $input (k STRING, seq INT, v INT) USING DELTA")
    sql(s"INSERT INTO $input VALUES ('a', 1, 1), ('b', 1, 2)")
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS ${ranked(s"$input WITH ('changeFeedMode'='log')")}"
    )
    val recorded = meta(view).lastVersion
    sql(s"INSERT INTO $input VALUES ('a', 2, 3), ('c', 1, 4)")
    losePublication(view)
    commits(view, recorded).map(_._1).headOption shouldBe Some("MERGE")
    crashStart()
    sql(s"INSERT INTO $input VALUES ('a', 1, 9), ('c', 2, 5)")
    refreshMv(view)
    assertMvCorrect(view, ranked(input))
    meta(view).lastVersion shouldBe mvDataVersion(view)
  }

  it("publishes an ordinary rank change once when the child committed before a driver crash") {
    val input = "asroc_ev"
    val child = "asroc_winner"
    val view  = "asroc_public"
    def create(name: String, query: String): Unit =
      sql(
        s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()

    sql(s"CREATE TABLE $input (k STRING, seq INT, v INT) USING DELTA")
    sql(s"INSERT INTO $input VALUES ('a', 1, 1), ('b', 1, 2)")
    create(child, ranked(s"$input WITH ('changeFeedMode'='log')"))
    create(view, s"SELECT k,v FROM $child WHERE v >= 0")
    val prior       = mvDataVersion(view)
    val priorCursor = cursors(view)

    sql(s"INSERT INTO $input VALUES ('a', 2, -3), ('c', 1, 4)")
    appendState(refresh(child)) shouldBe "ranked"
    assertMvCorrect(child, ranked(input))
    val committedChild = mvDataVersion(child)
    meta(child).lastVersion shouldBe committedChild
    mvDataVersion(view) shouldBe prior
    crashStart()

    val expected = s"SELECT k,v FROM (${ranked(input)}) winners WHERE v >= 0"
    assertMvCorrect(view, "SELECT * FROM VALUES ('a', 1), ('b', 2) AS prior(k,v)")
    cursors(view) shouldBe priorCursor
    refreshMv(child)
    mvDataVersion(child) shouldBe committedChild
    refreshMv(view)
    assertMvCorrect(view, expected)
    cursors(view).values.toSeq shouldBe Seq(committedChild)
    val publicVersion = mvDataVersion(view)
    publicVersion shouldBe prior + 1
    refreshMv(view)
    mvDataVersion(view) shouldBe publicVersion

    sql(s"INSERT INTO $input VALUES ('a', 1, 9), ('b', 2, 5)")
    refreshMv(child)
    refreshMv(view)
    assertMvCorrect(view, expected)

  }

  it("recovers a lost refresh of per-key MAX_BY kept as summaries") {
    val feed     = new Feed("asrs", summarized)
    val recorded = lose(feed, "summarized")
    crashStart()
    recovered(feed, "summarized", recorded)
  }

  it("publishes a lost refresh when its application ends, then keeps the view as its state") {
    val feed     = new Feed("asrp", grouped)
    val recorded = lose(feed, "grouped")
    coldStart()
    // The application's end published the refresh's state, which records the version the refresh wrote.
    meta(feed.view).lastVersion should be > recorded
    meta(feed.view).lastVersion shouldBe mvDataVersion(feed.view)
    feed.check()
    feed.append("('a', 5, 3), ('e', 1, 1)")
    appendState(refresh(feed.view)) shouldBe "grouped"
    feed.check()
  }
}
