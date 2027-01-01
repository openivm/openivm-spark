package org.openivm.spark.commands

import java.io.File
import java.net.URI
import java.nio.file.Files

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Views with a relation-local lookup input whose own table goes a month without a refresh, so Delta's log cleanup
  * removes the history of the version they recorded (#327). Each scenario covers a plain lookup view, a clocked view
  * over it and an aggregate over it, under AUTO and INCREMENTAL STRICT.
  */
class OwnLogExpiryLookupSpec extends IvmParitySpecBase("own-log-expiry-lookup") with CdfMode {
  import OwnLogExpiryLookupSpec.View

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"         -> "UTC",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  // Every second commit to a table writes a checkpoint, which lets log cleanup run.
  private val defaults = Seq(
    "spark.databricks.delta.properties.defaults.checkpointInterval"           -> "2",
    "spark.databricks.delta.properties.defaults.deletedFileRetentionDuration" -> "interval 90 days"
  )

  private def meta(mv: String) = MvCatalog.lookup(spark, TableIdentifier(mv)).get

  private def logDir(mv: String) = new File(new URI(meta(mv).location + "/_delta_log"))

  private def removed(mv: String, version: Long) = !new File(logDir(mv), f"$version%020d.json").exists()

  // With in-commit timestamps off, Delta dates a commit by its log files. Date every file of the log a month back.
  private def ageLog(mv: String): Unit = {
    val month = System.currentTimeMillis() - 31L * 24 * 3600 * 1000
    val walk  = Files.walk(logDir(mv).toPath)
    try walk.iterator().asScala.map(_.toFile).filter(_.isFile).foreach(_.setLastModified(month) shouldBe true)
    finally walk.close()
    DeltaLog.clearCache()
  }

  private def vacuum(mv: String): Unit = {
    val before = mvDataVersion(mv)
    (1 to 2).foreach(_ => spark.sql(s"VACUUM delta.`${meta(mv).location}` RETAIN 2160 HOURS").collect())
    mvDataVersion(mv) shouldBe before + 4
  }

  private def refresh(mv: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> row.getAs[String]("reason")
  }

  /** A source, a lookup read through its change feed, and the three view shapes over them under both policies. */
  private final class Scenario(prefix: String) {
    val src = s"${prefix}_src"
    val lkp = s"${prefix}_lkp"

    private def row(id: Int, g: String, v: Int, owner: String) =
      s"($id, '$g', $v, '$owner', TIMESTAMP'2020-01-01 00:00:00' + INTERVAL $id SECONDS)"

    private def lookup(options: String) = s"(SELECT id, max(tag) AS tag FROM $lkp$options GROUP BY id)"

    private val shapes: Seq[(String, String => String)] = Seq(
      "lkc" -> (sub => s"SELECT d.id, d.v, o.tag FROM $src d LEFT JOIN $sub o ON d.owner = o.id"),
      "lkcc" -> (sub => s"""WITH cutoff AS (SELECT current_timestamp() AS ts),
           |events AS (SELECT e.* FROM $src e CROSS JOIN cutoff WHERE e.ts <= cutoff.ts),
           |states AS (SELECT *, lead(v) OVER (PARTITION BY g ORDER BY id, struct(*)) AS following FROM events)
           |SELECT coalesce(s.g, '-') AS k, s.id, s.following, o.tag FROM states s
           |LEFT JOIN $sub o ON s.owner = o.id""".stripMargin),
      "agg" -> (sub =>
        s"SELECT d.g, COUNT(*) AS n, SUM(d.v) AS s, max(o.tag) AS t FROM $src d LEFT JOIN $sub o ON d.owner = o.id " +
          "GROUP BY d.g"
      )
    )

    val views: Seq[View] = {
      defaults.foreach { case (k, v) => spark.conf.set(k, v) }
      try {
        val props = "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
        spark.sql(s"CREATE TABLE $src (id INT, g STRING, v INT, owner STRING, ts TIMESTAMP) USING DELTA $props")
        spark.sql(s"INSERT INTO $src VALUES ${row(1, "a", 10, "x")}, ${row(2, "b", 20, "y")}, ${row(3, "a", 30, "x")}")
        spark.sql(s"CREATE TABLE $lkp (id STRING, tag STRING) USING DELTA $props")
        spark.sql(s"INSERT INTO $lkp VALUES ('x', 'X'), ('y', 'Y')")
        val local = lookup(" WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')")
        for ((shape, body) <- shapes; strict <- Seq(false, true)) yield {
          val view   = View(s"${prefix}_${shape}_${if (strict) "strict" else "auto"}", strict, body(lookup("")))
          val policy = if (strict) "REFRESH POLICY INCREMENTAL STRICT " else ""
          sql(
            s"CREATE MATERIALIZED VIEW ${view.name} TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
              s"${policy}AS ${body(local)}"
          )
          view
        }
      } finally defaults.foreach { case (k, _) => spark.conf.unset(k) }
    }

    private var next = 4

    /** Inserts a source row, updating the lookup on even attempts, then deletes the oldest source row on odd ones. */
    def change(): Unit = {
      spark.sql(s"INSERT INTO $src VALUES ${row(next, if (next % 2 == 0) "b" else "a", next * 10, "y")}")
      if (next % 2 == 0) spark.sql(s"UPDATE $lkp SET tag = 'Y$next' WHERE id = 'y'")
      else spark.sql(s"DELETE FROM $src WHERE id = ${next - 3}")
      next += 1
    }

    def refreshed(
        views: Seq[View] = views,
        expected: (String, String) => Any = (outcome, _) => outcome shouldBe "incremental_executed"
    ): Unit = views.foreach { view =>
      withClue(s"${view.name}: ") {
        val (outcome, reason) = refresh(view.name)
        expected(outcome, reason)
        assertMvCorrect(view.name, view.oracle)
      }
    }
  }

  it("proves its own write once the checkpoint that write takes lets log cleanup remove the version it started from") {
    val s = new Scenario("olx_w")
    s.change()
    s.refreshed()
    val recorded = s.views.map(v => v -> meta(v.name).lastVersion)
    s.views.foreach(v => ageLog(v.name))
    (1 to 3).foreach { _ =>
      s.change()
      s.refreshed()
    }
    recorded.foreach { case (v, version) => withClue(s"${v.name}: ")(removed(v.name, version) shouldBe true) }
  }

  it("stays incremental when maintenance after its last refresh lets log cleanup remove the version it recorded") {
    val s = new Scenario("olx_m")
    s.change()
    s.refreshed()
    val recorded = s.views.map(v => v -> meta(v.name).lastVersion)
    s.views.foreach { v =>
      ageLog(v.name)
      vacuum(v.name)
      withClue(s"${v.name}: ")(removed(v.name, recorded.toMap.apply(v)) shouldBe true)
    }
    (1 to 2).foreach { _ =>
      s.change()
      s.refreshed()
    }
  }

  it(
    "rebuilds an AUTO view, and refuses a STRICT one until AUTO, after log cleanup removed what its stopped write proves"
  ) {
    val s = new Scenario("olx_s")
    s.change()
    s.refreshed()
    val recorded = s.views.map(v => v.name -> meta(v.name).lastVersion).toMap
    s.views.foreach { v =>
      vacuum(v.name)
      ageLog(v.name)
    }
    s.change()
    // A refresh that stops after its write: the write's checkpoint lets log cleanup remove the maintenance after the
    // recorded version, and the catalog still records that version.
    s.views.foreach { v =>
      val stop = intercept[IllegalStateException] {
        CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("stopped"))(
          refresh(v.name)
        )
      }
      stop.getMessage should include("stopped")
      withClue(s"${v.name}: ") {
        meta(v.name).lastVersion shouldBe recorded(v.name)
        removed(v.name, recorded(v.name) + 1L) shouldBe true
      }
    }
    val (strict, auto) = s.views.partition(_.strict)
    (1 to 3).foreach { attempt =>
      s.change()
      s.refreshed(
        auto,
        (outcome, reason) =>
          if (attempt == 1) (outcome, reason) shouldBe ("full_refresh_executed" -> "state_lag")
          else outcome shouldBe "incremental_executed"
      )
      strict.foreach { v =>
        val refused = intercept[IllegalStateException](refresh(v.name))
        refused.getMessage should include("state_lag")
        refused.getMessage should include("RESUME INPUTS FROM CURRENT SNAPSHOT")
        refused.getMessage should include(v.name)
        meta(v.name).lastVersion shouldBe recorded(v.name)
      }
    }
    strict.foreach(v => sql(s"ALTER MATERIALIZED VIEW ${v.name} SET REFRESH POLICY AUTO"))
    s.change()
    s.refreshed(strict, (outcome, reason) => (outcome, reason) shouldBe ("full_refresh_executed" -> "state_lag"))
    s.change()
    s.refreshed()
  }
}

object OwnLogExpiryLookupSpec {
  final case class View(name: String, strict: Boolean, oracle: String)
}
