package org.openivm.spark.commands

import java.io.File
import java.net.URI
import java.nio.file.{Files, Paths}

import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaCommitClassifier,
  FeatureGate,
  MvCatalog,
  OpenIvmInputRebaselineRequiredException,
  RetainedDeltaRows
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A view with a relation-local Delta input whose change data feed was turned off (#318). While the feed of a `cdf`
  * input is off, every refresh refuses and names the ALTER TABLE that turns it on. Once it is on again, AUTO rebuilds
  * the view once from its inputs' current snapshots without reading the commits made while it was off, and the other
  * policies refuse and name RESUME INPUTS. A `log` input reads its log, which needs no change data, across
  * the feed turned off and on again and stays incremental (#464).
  */
class InputChangeFeedToggleSpec extends IvmParitySpecBase("input-change-feed-toggle") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val hash    = "0123456789abcdef0123456789abcdef"
  private val rebuilt = "correctness_repair_executed" -> "delta_input_history_rebuilt"
  private val enable  = """ALTER TABLE \S+ SET TBLPROPERTIES \('delta\.enableChangeDataFeed' = 'true'\)""".r

  private def messages(failure: Throwable): String =
    Iterator.iterate(failure)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString(" <- ")

  private final class Lookup(
      label: String,
      policy: String = "",
      mode: String = "cdf",
      skip: Boolean = false,
      clocked: Boolean = false
  ) {
    val src = s"icft_${label}_src"
    val lkp = s"icft_${label}_lkp"
    val mv  = s"icft_${label}_mv"

    private def body(options: String): String = {
      val lookup = s"(SELECT id, max(tag) AS tag FROM $lkp$options GROUP BY id)"
      if (!clocked) s"SELECT d.id, d.v, o.tag FROM $src d LEFT JOIN $lookup o ON d.owner = o.id"
      else
        s"""WITH cutoff AS (SELECT current_timestamp() AS ts),
           |events AS (SELECT e.* FROM $src e CROSS JOIN cutoff WHERE e.ts <= cutoff.ts),
           |states AS (SELECT *, lead(v) OVER (PARTITION BY g ORDER BY id) AS following FROM events)
           |SELECT coalesce(s.g, '-') AS k, s.id, s.following, o.tag FROM states s
           |LEFT JOIN $lookup o ON s.owner = o.id""".stripMargin
    }
    private val query = body("")

    sql(s"CREATE TABLE $src (id INT, g STRING, v INT, owner STRING, ts TIMESTAMP) USING DELTA")
    sql(
      s"INSERT INTO $src VALUES (1, 'a', 10, 'x', TIMESTAMP '2024-01-01'), (2, 'b', 20, 'y', TIMESTAMP '2024-01-02')"
    )
    sql(s"CREATE TABLE $lkp (id STRING, tag STRING) USING DELTA")
    sql(s"INSERT INTO $lkp VALUES ('x', 'X')")
    sql(s"INSERT INTO $lkp VALUES ('y', 'Y')")
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') $policy AS " +
        body(s" WITH ('changeFeedMode'='$mode','skipChangeCommits'='$skip')")
    )
    change(0)
    refresh()._1 shouldBe "incremental_executed"
    correct()

    def refresh(): (String, String) = {
      val row = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
      row.getAs[String]("outcome") -> row.getAs[String]("reason")
    }

    def change(n: Int): Unit = {
      val (g, owner) = if (n % 2 == 0) ("a", "x") else ("b", "y")
      sql(s"UPDATE $src SET v = v + 1 WHERE id = 1")
      sql(s"INSERT INTO $src VALUES (${10 + n}, '$g', ${100 + n}, '$owner', TIMESTAMP '2024-02-01')")
    }

    def feed(table: String, enabled: Boolean): Unit =
      spark.sql(s"ALTER TABLE $table SET TBLPROPERTIES ('delta.enableChangeDataFeed'='$enabled')").collect()

    // Writes to both inputs, made while a change feed is off.
    def gapWrites(): Unit = {
      sql(s"UPDATE $lkp SET tag = concat(tag, '2') WHERE id = 'x'")
      sql(s"INSERT INTO $lkp VALUES ('z', 'Z')")
      sql(s"INSERT INTO $src VALUES (50, 'a', 500, 'z', TIMESTAMP '2024-01-15')")
      sql(s"DELETE FROM $src WHERE id = 2")
    }

    def correct(): Unit = assertMvCorrect(mv, query)

    def correctSkipped(): Unit =
      assertMvCorrect(mv, query.replace(lkp, "(SELECT * FROM VALUES ('x','X'), ('y','Y'), ('z','Z') AS t(id,tag))"))

    /** The catalog, cursors and retained state describe the view's table and its inputs' current versions. */
    def consistent(): Unit = {
      val meta   = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get
      val name   = MvCommandHelper.metaName(meta.name)
      val latest = meta.sourceTables.map(s => s -> DeltaCommitClassifier.latestVersion(spark, s)).toMap
      meta.lastVersion shouldBe mvDataVersion(mv)
      latest.foreach { case (source, version) =>
        meta.changeWatermarks(source) shouldBe ChangeWatermark.DeltaVersion(version)
      }
      CdfWatermarkCatalog.getAll(spark, name, meta.sourceTables) shouldBe latest
      RetainedDeltaRows.pending(spark, name) shouldBe None
    }

    def progress(): (Long, Long, Map[String, Long], Option[String], Vector[String]) = {
      val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get
      val name = MvCommandHelper.metaName(meta.name)
      (
        mvDataVersion(mv),
        meta.lastVersion,
        CdfWatermarkCatalog.getAll(spark, name, meta.sourceTables),
        RetainedDeltaRows.pending(spark, name),
        spark.table(mv).collect().iterator.map(_.toString).toVector.sorted
      )
    }

    def rebuildsThenStaysIncremental(n: Int): Unit = {
      change(n)
      refresh() shouldBe rebuilt
      correct()
      consistent()
      change(n + 1)
      refresh()._1 shouldBe "incremental_executed"
      correct()
      consistent()
    }
  }

  it("refuses while the change feed of a cdf input is off and names the ALTER TABLE that turns it on") {
    Seq[(String, Lookup => String)]("lookup" -> (_.lkp), "driving" -> (_.src)).foreach { case (label, input) =>
      withClue(label) {
        val view  = new Lookup(s"off_$label")
        val table = input(view)
        view.feed(table, enabled = false)
        view.change(1)
        val before = view.progress()
        val error  = intercept[IllegalStateException](view.refresh())
        error.getMessage should include(table)
        error.getMessage should include(view.mv)
        val statement = enable.findFirstIn(error.getMessage).getOrElse(fail(error.getMessage))
        view.progress() shouldBe before
        intercept[IllegalStateException](view.refresh()).getMessage shouldBe error.getMessage
        view.progress() shouldBe before
        spark.sql(statement).collect()
        view.rebuildsThenStaysIncremental(2)
      }
    }
  }

  it("rebuilds AUTO views once after a cdf input's change feed was turned off and on with writes in between") {
    Seq[(Lookup, Lookup => String)](
      new Lookup("gap_lookup")                -> (_.lkp),
      new Lookup("gap_driving")               -> (_.src),
      new Lookup("gap_clock", clocked = true) -> (_.lkp)
    ).foreach { case (view, input) =>
      withClue(view.mv) {
        view.feed(input(view), enabled = false)
        view.gapWrites()
        view.feed(input(view), enabled = true)
        view.rebuildsThenStaysIncremental(1)
      }
    }
  }

  it("refuses STRICT and INCREMENTAL views after a change feed gap until SET REFRESH POLICY AUTO rebuilds them") {
    Seq("strict" -> "REFRESH POLICY INCREMENTAL STRICT", "incremental" -> "REFRESH POLICY INCREMENTAL").foreach {
      case (label, policy) =>
        withClue(label) {
          val view = new Lookup(s"gap_$label", policy)
          view.feed(view.lkp, enabled = false)
          view.change(1)
          val off = intercept[IllegalStateException](view.refresh()).getMessage
          off should include(view.lkp)
          enable.findFirstIn(off) should not be empty
          off should include(s"ALTER MATERIALIZED VIEW ${view.mv} RESUME INPUTS FROM CURRENT SNAPSHOT")
          view.gapWrites()
          view.feed(view.lkp, enabled = true)
          val before = view.progress()
          val gap    = messages(intercept[Exception](view.refresh()))
          gap should include(view.lkp)
          gap should include("change data feed")
          gap should include(s"ALTER MATERIALIZED VIEW ${view.mv} RESUME INPUTS FROM CURRENT SNAPSHOT")
          view.progress() shouldBe before
          sql(s"ALTER MATERIALIZED VIEW ${view.mv} SET REFRESH POLICY AUTO")
          view.progress() shouldBe before
          view.rebuildsThenStaysIncremental(2)
        }
    }
  }

  it("keeps a view incremental across the change feed of its log-mode lookup turned off and on, without a rebuild") {
    val view = new Lookup("log_off", mode = "log")
    view.feed(view.lkp, enabled = false)
    view.gapWrites()
    view.change(1)
    view.refresh()._1 shouldBe "incremental_executed"
    view.correct()
    view.consistent()
    view.feed(view.lkp, enabled = true)
    view.change(2)
    view.refresh()._1 shouldBe "incremental_executed"
    view.correct()
    view.consistent()
  }

  it("rebuilds a skipping subscription across a feed toggle without accepting an update inside the gap") {
    val view  = new Lookup("gap_skip", skip = true)
    val files = spark.table(view.lkp).inputFiles.toSet
    view.feed(view.lkp, enabled = false)
    view.gapWrites()
    view.feed(view.lkp, enabled = true)
    view.change(1)
    val retired = Paths.get(new URI((files -- spark.table(view.lkp).inputFiles).head))
    val saved   = retired.resolveSibling(retired.getFileName.toString + ".saved")
    val before  = view.progress()
    Files.move(retired, saved)
    try {
      val refusal = intercept[OpenIvmInputRebaselineRequiredException] {
        sql(s"ALTER MATERIALIZED VIEW ${view.mv} RESUME INPUTS FROM CURRENT SNAPSHOT")
      }
      refusal.getMessage should include("Restore the missing Delta")
      view.progress() shouldBe before
    } finally Files.move(saved, retired)
    view.refresh() shouldBe rebuilt
    view.correctSkipped()
    view.consistent()
    view.change(2)
    view.refresh()._1 shouldBe "incremental_executed"
    view.correctSkipped()
  }
}
