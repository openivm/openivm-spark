package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class WrappedStoredRowsCdfSpec extends IvmParitySpecBase("wrapped-stored-rows") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  for (shape <- Seq("cte", "window", "lookup", "subscription")) {
    it(s"accepts only summation roundoff in a $shape and rejects a wrong untouched group") {
      val src  = s"wsr_${shape}_src"
      val view = s"wsr_${shape}_mv"
      val dim  = s"wsr_${shape}_dim"
      sql(s"CREATE TABLE $src (region STRING, day INT, v DOUBLE) USING DELTA")
      sql(s"INSERT INTO $src VALUES ('a',1,1D),('a',1,2D),('a',1,3D)")
      val subscription = "WITH ('changeFeedMode'='cdf', 'skipChangeCommits'='false')"
      val query = shape match {
        case "lookup" | "subscription" =>
          val options = if (shape == "subscription") subscription else ""
          sql(s"CREATE TABLE $dim (region STRING, label STRING) USING DELTA")
          sql(s"INSERT INTO $dim VALUES ('a','A'),('b','B')")
          s"""WITH facts AS (SELECT region, SUM(v) AS total, COUNT(*) AS n FROM $src $options GROUP BY region)
             |SELECT f.region, d.label, f.total, f.n FROM facts f LEFT JOIN $dim $options d ON f.region=d.region""".stripMargin
        case "window" =>
          s"""WITH daily AS (SELECT region, day, SUM(v) AS total, COUNT(*) AS n FROM $src GROUP BY region, day)
             |SELECT region, day, total, n, ROW_NUMBER() OVER (PARTITION BY region ORDER BY day DESC, STRUCT(*)) AS rn
             |FROM daily""".stripMargin
        case _ =>
          s"""WITH filtered AS (SELECT region, v FROM $src WHERE day > 0)
             |SELECT region, SUM(v) AS total, COUNT(*) AS n FROM filtered GROUP BY region""".stripMargin
      }
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
      def meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
      if (shape == "lookup") meta.properties.contains(ClockedCdf.Property) shouldBe true
      def advance(): Unit = sql(s"INSERT INTO $src VALUES ('b',2,4D)").collect()
      def historical(value: String): Unit = {
        CommandLocalState.withDmlBypass {
          sql(s"UPDATE delta.`${meta.location}` SET total=$value WHERE region='a'").collect()
        }
        acknowledgeTarget(view)
        ExactTextCdf.forgetProofsForTesting()
      }
      advance()
      refreshMv(view)
      assertMvCorrect(view, query.replace(subscription, ""))
      historical("6.000000000000001D")
      advance()
      refreshMv(view)
      historical("1006D")
      if (shape == "subscription") refreshMv(view)
      advance()
      val before = meta
      if (shape == "subscription")
        intercept[DeltaInputRefresh.UnprovenTarget](refreshMv(view)).getMessage should include(
          "historical CDF text cut"
        )
      else {
        intercept[AnalysisException](refreshMv(view)).getMessage should include("historical CDF text cut")
        ExactTextCdf.storedRowsChanged(spark, meta) shouldBe true
      }
      meta shouldBe before
      mvDataVersion(view) shouldBe before.lastVersion
    }
  }
}
