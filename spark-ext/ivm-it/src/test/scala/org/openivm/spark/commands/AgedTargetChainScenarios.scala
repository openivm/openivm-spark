package org.openivm.spark.commands

import java.io.File
import java.net.URI

import org.apache.spark.SPARK_VERSION
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** A parent view with a downstream child, refreshed once its own last commit is older than the deleted-file
  * retention, with and without maintenance in between. The parent's refresh reads its pre-refresh rows after
  * writing newer versions (#307).
  */
abstract class AgedTargetChainScenarios extends IvmParitySpecBase("aged-target-chain") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"         -> "UTC",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private def location(mv: String): String =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.location

  // Delta dates a commit by its log file. Date the view's log 8 days back, past the 7-day default retention.
  private def ageTarget(mv: String): Unit = {
    val week = System.currentTimeMillis() - 8L * 24 * 3600 * 1000
    new File(new URI(location(mv) + "/_delta_log"))
      .listFiles()
      .filter(f => f.isFile && !f.getName.startsWith("."))
      .foreach(_.setLastModified(week))
    DeltaLog.clearCache()
  }

  private def chain(
      prefix: String,
      parentQuery: String => String,
      childQuery: String => String,
      optimize: Boolean
  ): Unit = {
    val (src, parent, child) = (s"${prefix}_${modeLabel}_src", s"${prefix}_${modeLabel}_p", s"${prefix}_${modeLabel}_c")
    sql(s"CREATE TABLE $src (id INT, g STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,'a',10),(2,'b',20),(3,'a',30)")
    sql(s"CREATE MATERIALIZED VIEW $parent AS ${parentQuery(src)}")
    sql(s"CREATE MATERIALIZED VIEW $child AS ${childQuery(parent)}")
    sql(s"INSERT INTO $src VALUES (4,'c',40)")
    refreshMv(parent)
    refreshMv(child)
    if (optimize) {
      val before = DeltaTableVersion.latest(spark, location(parent))
      spark.sql(s"OPTIMIZE delta.`${location(parent)}`").collect()
      DeltaTableVersion.latest(spark, location(parent)) shouldBe before + 1
    }
    ageTarget(parent)
    Seq("(5,'a',50)", "(6,'d',60)").foreach { row =>
      sql(s"INSERT INTO $src VALUES $row")
      refreshMv(parent)
      refreshMv(child)
      assertMvCorrect(parent, parentQuery(src))
      assertMvCorrect(child, childQuery(s"(${parentQuery(src)}) parent_rows"))
    }
  }

  private val aggregate = (s: String) => s"SELECT g, SUM(v) AS total, COUNT(*) AS cnt FROM $s GROUP BY g"
  private val bigGroups = (p: String) => s"SELECT g, total FROM $p WHERE total > 25"
  private val having    = (s: String) => s"SELECT g, SUM(v) AS total FROM $s GROUP BY g HAVING SUM(v) > 15"
  private val allGroups = (p: String) => s"SELECT g, total FROM $p"

  // On Spark 4.1 a CDF child then reads this parent at the version it last consumed, which still fails on its own.
  private def consumerGap(name: String)(body: => Unit): Unit =
    if (modeLabel == "cdf" && SPARK_VERSION.startsWith("4."))
      ignore(name)(body) /* TODO: #290, the CDF consumer's read of its aged parent */
    else it(name)(body)
  consumerGap("refreshes an aggregate parent and its child a week after OPTIMIZE") {
    chain("agi_agg", aggregate, bigGroups, optimize = true)
  }

  consumerGap("refreshes an aggregate parent and its child a week after its last refresh") {
    chain("agi_quiet", aggregate, bigGroups, optimize = false)
  }

  it("refreshes a HAVING parent and its child a week after OPTIMIZE") {
    chain("agi_having", having, allGroups, optimize = true)
  }

  it("refreshes a HAVING parent and its child a week after its last refresh") {
    chain("agi_hquiet", having, allGroups, optimize = false)
  }

  consumerGap("refreshes a scalar aggregate parent and its child a week after its last refresh") {
    chain(
      "agi_scalar",
      s => s"SELECT SUM(v) AS total, COUNT(*) AS cnt FROM $s",
      p => s"SELECT total, cnt FROM $p WHERE cnt > 0",
      optimize = false
    )
  }

  consumerGap("refreshes a MAX parent and its child a week after its last refresh") {
    chain(
      "agi_max",
      s => s"SELECT g, MAX(v) AS top FROM $s GROUP BY g",
      p => s"SELECT g, top FROM $p WHERE top > 15",
      optimize = false
    )
  }

  it("refreshes a ROW_NUMBER parent and its child a week after its last refresh") {
    chain(
      "agi_rank",
      s => s"SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn FROM $s",
      p => s"SELECT g, MAX(rn) AS n FROM $p GROUP BY g",
      optimize = false
    )
  }

  it("refreshes a projection parent and its grouped child a week after OPTIMIZE") {
    chain(
      "agi_proj",
      s => s"SELECT id, g, v FROM $s WHERE v > 15",
      p => s"SELECT g, COUNT(*) AS n FROM $p GROUP BY g",
      optimize = true
    )
  }
}

class AgedTargetChainSpec    extends AgedTargetChainScenarios with InterceptMode
class AgedTargetChainCdfSpec extends AgedTargetChainScenarios with CdfMode
