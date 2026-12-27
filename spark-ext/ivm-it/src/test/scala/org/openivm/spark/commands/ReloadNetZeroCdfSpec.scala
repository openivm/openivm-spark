package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{CommitInfo, FileAction}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A reload that deletes an input's rows and inserts the same rows again, as an in-place seed reload does, changes no
  * view that reads the input. Its readers consume it without a commit and their cursors advance, whether the input has
  * a change data feed or is read from its Delta log (#459), and when another input is a stream whose micro-batch was
  * empty (#541).
  */
class ReloadNetZeroCdfSpec extends IvmParitySpecBase("reload-net-zero") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                               -> "false",
    "spark.databricks.delta.properties.defaults.enableDeletionVectors" -> "true"
  )

  private val hash = "0123456789abcdef0123456789abcdef"
  private val rows = "('a', 'A1', 1), ('a', 'A2', 2), ('b', 'B1', 1), ('c', 'C1', 1)"

  private def readers(p: String): Seq[(String, String)] = Seq(
    s"${p}_proj" -> s"SELECT k, name, ts FROM ${p}_seed",
    s"${p}_latest" -> (s"SELECT k, name, ts FROM (SELECT k, name, ts, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts " +
      s"DESC, STRUCT(*)) AS rn FROM ${p}_seed) x WHERE rn = 1"),
    s"${p}_count" -> s"SELECT k, COUNT(*) AS n FROM ${p}_seed GROUP BY k",
    s"${p}_join"  -> s"SELECT f.id, f.amount, s.name FROM ${p}_facts f JOIN ${p}_seed s ON f.k = s.k"
  )

  /** A seed, with a change data feed or without, and its readers. */
  private def seeded(p: String, feed: Boolean): Seq[(String, String)] = {
    sql(s"CREATE TABLE ${p}_facts (id INT, k STRING, amount INT) USING DELTA")
    sql(s"INSERT INTO ${p}_facts VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)")
    spark.sql(
      s"CREATE TABLE ${p}_seed (k STRING, name STRING, ts INT) USING DELTA " +
        s"TBLPROPERTIES ('delta.enableChangeDataFeed' = '$feed')"
    )
    spark.sql(s"INSERT INTO ${p}_seed VALUES $rows")
    readers(p).foreach { case (view, query) =>
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
    }
    readers(p)
  }

  private def outcome(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def reload(p: String, values: String): Unit = {
    spark.sql(s"DELETE FROM ${p}_seed")
    spark.sql(s"INSERT INTO ${p}_seed VALUES $values")
  }

  private def skips(view: String, query: String, round: String): Unit =
    withClue(s"$view, $round: ") {
      val before = mvDataVersion(view)
      outcome(view) shouldBe "cdf_net_zero_skip"
      mvDataVersion(view) shouldBe before
      outcome(view) shouldBe "no_pending_deltas"
      assertMvCorrect(view, query)
    }

  private def writes(view: String, query: String): Unit =
    withClue(s"$view after a change: ") {
      val before = mvDataVersion(view)
      outcome(view) shouldBe "incremental_executed"
      mvDataVersion(view) should be > before
      assertMvCorrect(view, query)
    }

  private def consumesWithoutCommit(p: String, feed: Boolean): Unit = {
    val views = seeded(p, feed)
    Seq("first", "second").foreach { round =>
      reload(p, rows)
      views.foreach { case (view, query) => skips(view, query, s"$round identical reload") }
    }
    spark.sql(s"DELETE FROM ${p}_seed WHERE name = 'A1'")
    spark.sql(s"INSERT INTO ${p}_seed VALUES ('a', 'A3', 3), ('d', 'D1', 1)")
    sql(s"INSERT INTO ${p}_facts VALUES (4, 'd', 40)")
    views.foreach { case (view, query) => writes(view, query) }
  }

  /** Runs the streaming table that keeps the positive values of `${p}_raw`. */
  private def stream(p: String, columns: String): Unit = {
    val status = spark
      .sql(
        s"CREATE STREAMING TABLE ${p}_st TBLPROPERTIES ('delta.enableChangeDataFeed'='true') " +
          s"OPTIONS ('trigger'='availableNow') AS SELECT $columns FROM STREAM(${p}_raw) WHERE v > 0"
      )
      .head()
    Option(spark.streams.get(status.getAs[String]("query_id"))).foreach(_.awaitTermination(120000L))
  }

  private def streamLog(p: String): DeltaLog =
    DeltaLog.forTable(spark, new Path(spark.sql(s"DESCRIBE DETAIL ${p}_st").head().getAs[String]("location")))

  /** A seed and a streaming table, and a ranking of the seed joined to the stream's `k` and `v`. */
  private def streamed(p: String, columns: String): (String, String) = {
    sql(s"CREATE TABLE ${p}_raw (k STRING, v INT, tags ARRAY<STRING>) USING DELTA")
    sql(s"INSERT INTO ${p}_raw VALUES ('a', 1, array('x')), ('b', 2, array('y'))")
    stream(p, columns)
    spark.sql(
      s"CREATE TABLE ${p}_seed (k STRING, name STRING, ts INT) USING DELTA " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
    )
    spark.sql(s"INSERT INTO ${p}_seed VALUES $rows")
    val view = s"${p}_ranked"
    val query = s"WITH live AS (SELECT k, v FROM ${p}_st) SELECT k, name, v FROM (SELECT s.k, s.name, live.v, " +
      s"ROW_NUMBER() OVER (PARTITION BY s.k ORDER BY s.ts DESC, STRUCT(*)) AS rn FROM ${p}_seed s " +
      "LEFT JOIN live ON s.k = live.k) x WHERE rn = 1"
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    view -> query
  }

  it("commits nothing for the readers of a change-feed input that a reload leaves unchanged") {
    consumesWithoutCommit("rnz_a", feed = true)
  }

  it("commits nothing for the readers of a Delta-log input that a reload leaves unchanged") {
    consumesWithoutCommit("rnz_b", feed = false)
  }

  it("writes the readers of an input that a reload changes") {
    Seq("rnz_c" -> true, "rnz_d" -> false).foreach { case (p, feed) =>
      val views = seeded(p, feed)
      reload(p, rows.replace("('b', 'B1', 1)", "('e', 'B1', 1)"))
      views.foreach { case (view, query) =>
        withClue(s"$view: ") {
          outcome(view) shouldBe "incremental_executed"
          assertMvCorrect(view, query)
        }
      }
    }
  }

  it("commits nothing when a reload meets a stream's empty micro-batch") {
    val stats = "spark.databricks.delta.stats.collect"
    spark.conf.set(stats, "true")
    try {
      // The view does not read the stream's array column, which the net-change check cannot group.
      val (view, query) = streamed("rnz_e", "k, v, tags")
      val log           = streamLog("rnz_e")
      Seq("first", "second").foreach { round =>
        val before = log.update().version
        sql("INSERT INTO rnz_e_raw VALUES ('z', -1, array('z'))")
        stream("rnz_e", "k, v, tags")
        // With file statistics, Delta commits the empty micro-batch without files.
        val commits = log.getChanges(before + 1L).toList.map(_._2)
        commits.flatMap(_.collect { case info: CommitInfo => info.operation }) should contain("STREAMING UPDATE")
        commits.flatMap(_.collect { case file: FileAction => file }) shouldBe empty
        reload("rnz_e", rows)
        skips(view, query, s"$round empty micro-batch")
      }
      sql("INSERT INTO rnz_e_raw VALUES ('c', 5, array('w'))")
      stream("rnz_e", "k, v, tags")
      reload("rnz_e", rows)
      writes(view, query)
    } finally spark.conf.unset(stats)
  }
}
