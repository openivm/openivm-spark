package org.openivm.spark.commands

import java.io.File
import java.net.URI

import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Maintenance can commit to a view's own table after its last refresh, and the view can then stay unrefreshed longer
  * than `delta.deletedFileRetentionDuration`. Delta 4.2 then refuses time travel to the last refresh's version (#305).
  */
class AgedTargetCdfSpec extends IvmParitySpecBase("aged-target") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"         -> "UTC",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private def location(mv: String): String =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.location

  private def guarded(mv: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def create(prefix: String, query: String => String, policy: String = ""): (String, String) = {
    val (src, mv) = (s"${prefix}_src", s"${prefix}_mv")
    sql(s"CREATE TABLE $src (id INT, g STRING, v INT, ts TIMESTAMP) USING DELTA")
    sql(
      s"INSERT INTO $src VALUES (1,'a',10,TIMESTAMP '2024-01-01'),(2,'b',20,TIMESTAMP '2024-01-02')," +
        "(3,'a',30,TIMESTAMP '2024-01-03')"
    )
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') $policy " +
        s"AS ${query(src)}"
    )
    sql(s"INSERT INTO $src VALUES (4,'b',40,TIMESTAMP '2024-01-04')")
    guarded(mv) shouldBe "incremental_executed"
    (src, mv)
  }

  private def maintain(mv: String, commits: Long, statements: String*): Unit = {
    val path   = location(mv)
    val before = DeltaTableVersion.latest(spark, path)
    statements.foreach(s => spark.sql(s.replace("<target>", s"delta.`$path`")).collect())
    DeltaTableVersion.latest(spark, path) shouldBe before + commits
  }

  // Delta dates a commit by its log file. Date the view's log 8 days back, past the 7-day default retention.
  private def ageTarget(mv: String): Unit = {
    val week = System.currentTimeMillis() - 8L * 24 * 3600 * 1000
    new File(new URI(location(mv) + "/_delta_log"))
      .listFiles()
      .filter(f => f.isFile && !f.getName.startsWith("."))
      .foreach(_.setLastModified(week))
    DeltaLog.clearCache()
  }

  private def refreshesAfterAWeek(src: String, mv: String, query: String => String): Unit = {
    ageTarget(mv)
    Seq("(5,'a',50,TIMESTAMP '2024-01-05')", "(6,'b',60,TIMESTAMP '2024-01-06')").foreach { row =>
      sql(s"INSERT INTO $src VALUES $row")
      guarded(mv) shouldBe "incremental_executed"
      assertMvCorrect(mv, query(src))
    }
  }

  private val projection = (src: String) => s"SELECT id, g, v FROM $src WHERE v > 15"

  it("refreshes a filtered projection a week after OPTIMIZE") {
    val (src, mv) = create("agt_proj", projection)
    maintain(mv, 1L, "OPTIMIZE <target>")
    refreshesAfterAWeek(src, mv, projection)
  }

  it("refreshes a strict projection a week after VACUUM") {
    val (src, mv) = create("agt_strict", projection, "REFRESH POLICY INCREMENTAL STRICT")
    maintain(mv, 2L, "VACUUM <target> RETAIN 168 HOURS")
    refreshesAfterAWeek(src, mv, projection)
  }

  it("refreshes a ROW_NUMBER window a week after OPTIMIZE") {
    val query     = (src: String) => s"SELECT id, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn FROM $src"
    val (src, mv) = create("agt_rn", query)
    maintain(mv, 1L, "OPTIMIZE <target>")
    refreshesAfterAWeek(src, mv, query)
  }

  it("refreshes the latest row per key a week after OPTIMIZE") {
    val query = (src: String) =>
      s"SELECT g, id, v FROM (SELECT g, id, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY ts DESC) AS rn FROM $src) " +
        "latest WHERE rn = 1"
    val (src, mv) = create("agt_last", query)
    maintain(mv, 1L, "OPTIMIZE <target>")
    refreshesAfterAWeek(src, mv, query)
  }

  it("refreshes a running SUM a week after a read-neutral property change and OPTIMIZE") {
    val query = (src: String) =>
      s"SELECT id, g, v, SUM(v) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) " +
        s"AS running FROM $src"
    val (src, mv) = create("agt_run", query)
    maintain(mv, 2L, "ALTER TABLE <target> SET TBLPROPERTIES ('delta.checkpointInterval'='20')", "OPTIMIZE <target>")
    refreshesAfterAWeek(src, mv, query)
  }

  it("refreshes a LAG window a week after OPTIMIZE") {
    val query     = (src: String) => s"SELECT id, g, v, LAG(v) OVER (PARTITION BY g ORDER BY id) AS pv FROM $src"
    val (src, mv) = create("agt_lag", query)
    maintain(mv, 1L, "OPTIMIZE <target>")
    refreshesAfterAWeek(src, mv, query)
  }

  it("still refuses a foreign write to the view's table a week after OPTIMIZE") {
    val (src, mv) = create("agt_foreign", projection, "REFRESH POLICY INCREMENTAL STRICT")
    maintain(mv, 2L, "OPTIMIZE <target>", "INSERT INTO <target> SELECT * FROM <target> LIMIT 1")
    ageTarget(mv)
    sql(s"INSERT INTO $src VALUES (5,'a',50,TIMESTAMP '2024-01-05')")
    val end = mvDataVersion(mv)
    intercept[IllegalStateException](guarded(mv)).getMessage should include("state_lag")
    mvDataVersion(mv) shouldBe end
  }
}
