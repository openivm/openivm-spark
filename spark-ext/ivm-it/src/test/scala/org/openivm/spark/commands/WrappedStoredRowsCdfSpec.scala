package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class WrappedStoredRowsCdfSpec extends IvmParitySpecBase("wrapped-stored-rows") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(
      FeatureGate.StateSyncAsyncEnabledKey                        -> "false",
      FeatureGate.ProfileRefreshKey                               -> "true",
      "spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true"
    )

  it("proves rounded sums and averages through a lookup with a hidden grouping key only for unambiguous groups") {
    sql("CREATE TABLE wsr_hidden_f (id STRING, route STRING, kind STRING, revision INT, v DOUBLE) USING DELTA")
    sql("CREATE TABLE wsr_hidden_d (route STRING, label STRING) USING DELTA")
    sql("INSERT INTO wsr_hidden_f VALUES ('a','x','p',1,1D),('a','x','p',1,2D),('a','x','p',1,3D)")
    sql("INSERT INTO wsr_hidden_d VALUES ('x','same'),('y','same')")
    val view = "wsr_hidden_mv"
    val query = """WITH g AS (SELECT id,route,kind,revision,SUM(v) total,AVG(v) mean,COUNT(*) n
                  | FROM wsr_hidden_f GROUP BY id,route,kind,revision)
                  |SELECT g.id,g.kind,g.revision,COALESCE(d.label,'missing') label,g.total,g.mean,g.n
                  |FROM g LEFT JOIN wsr_hidden_d d ON g.route=d.route""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    def meta            = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    def advance(): Unit = sql("INSERT INTO wsr_hidden_f VALUES ('b','x','q',2,5D)").collect()
    def change(set: String): Unit = {
      CommandLocalState.withDmlBypass {
        sql(s"UPDATE delta.`${meta.location}` SET $set WHERE id='a' AND n=3").collect()
      }
      acknowledgeTarget(view)
      ExactTextCdf.forgetProofsForTesting()
    }
    def refused(): Unit = {
      val before = meta
      intercept[AnalysisException](refreshMv(view)).getMessage should include("historical CDF text cut")
      meta shouldBe before
      mvDataVersion(view) shouldBe before.lastVersion
    }
    advance()
    refreshMv(view)
    assertMvCorrect(view, query)
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(r => r.viewName.endsWith(view) && r.stepName == "scoped_group_repair") shouldBe true
    change("total=6.000000000000001D,mean=2.0000000000000004D")
    advance()
    refreshMv(view)
    change("total=1006D")
    advance()
    refused()
    change("total=6D,mean=2D,label='wrong'")
    refused()
    change("label='same'")
    sql("INSERT INTO wsr_hidden_f VALUES ('a','y','p',1,4D)")
    refreshMv(view)
    assertMvCorrect(view, query)
    change("total=6.000000000000001D")
    advance()
    refused()
  }

  it("keeps exact evidence for collisions of a derived key above two lookups") {
    sql("CREATE TABLE wsr_expr_f (k STRING, v DOUBLE) USING DELTA")
    sql("CREATE TABLE wsr_expr_d (k STRING, note STRING) USING DELTA")
    sql("INSERT INTO wsr_expr_f VALUES ('A',1D),('A',2D),('A',3D)")
    val q = """WITH g AS (SELECT k AS renamed,SUM(v) total FROM wsr_expr_f GROUP BY k)
              |SELECT lower(g.renamed) AS folded, g.total, a.note AS first_note,b.note AS second_note
              |FROM g LEFT JOIN wsr_expr_d a ON a.k=g.renamed LEFT JOIN wsr_expr_d b ON b.k=g.renamed""".stripMargin
    def compare(): Boolean = {
      val expected = spark.sql(q)
      val proof    = FloatingSums.derivation(expected.queryExecution.analyzed).get
      val held =
        expected.selectExpr("folded", "IF(total=6D,6.000000000000001D,total) total", "first_note", "second_note")
      FloatingSums.differs(held, org.apache.spark.sql.openivm.StreamingDatasetAccess.ofRows(spark, proof.plan), proof)
    }
    compare() shouldBe false
    sql("INSERT INTO wsr_expr_f VALUES ('a',5D)")
    compare() shouldBe true
  }

  it("requires a singleton when the lookup or spine supplies every output key") {
    sql("CREATE TABLE wsr_spine_f (k STRING, v DOUBLE) USING DELTA")
    sql("CREATE TABLE wsr_spine_d (k STRING, label STRING) USING DELTA")
    sql("INSERT INTO wsr_spine_f VALUES ('x',1D),('x',2D),('x',3D),('y',7D)")
    sql("INSERT INTO wsr_spine_d VALUES ('x','one'),('y','two'),('z','unmatched')")
    val grouped = "(SELECT k,SUM(v) total FROM wsr_spine_f GROUP BY k) g"
    val dim     = "wsr_spine_d d"
    def check(collision: Boolean): Unit =
      for (from <- Seq(s"$grouped LEFT JOIN $dim", s"$dim LEFT JOIN $grouped", s"$dim INNER JOIN $grouped")) {
        val expected = spark.sql(s"SELECT COALESCE(d.label,'missing') label,g.total FROM $from ON g.k=d.k")
        val proof    = FloatingSums.derivation(expected.queryExecution.analyzed).get
        val replay   = org.apache.spark.sql.openivm.StreamingDatasetAccess.ofRows(spark, proof.plan)
        val held     = expected.selectExpr("label", "IF(total=6D,6.000000000000001D,total) total")
        withClue(from)(FloatingSums.differs(held, replay, proof) shouldBe collision)
      }
    check(collision = false)
    sql("UPDATE wsr_spine_d SET label='one' WHERE k='y'")
    check(collision = true)
  }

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
