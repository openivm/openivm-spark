package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.functions.{abs, coalesce, col, lit}
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class FloatingSumProofCdfSpec extends IvmParitySpecBase("floating-sum-proof") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey   -> "false",
    FeatureGate.StatePathKey               -> s"$warehouseDir/state",
    "spark.databricks.delta.stats.collect" -> "true"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  /** `view` holds the rows of `query`, exactly but for each column of `scales` other than `keys`, which may differ
    * by 1e-12 of the scale `scales` gives its group.
    */
  private def assertCorrect(view: String, query: String, keys: Seq[String], scales: String): Unit = {
    val expected      = spark.sql(query)
    val stored        = spark.table(view).select(expected.columns.toSeq.map(c => col(s"`$c`")): _*)
    val scale         = spark.sql(scales)
    val floating      = scale.columns.toSeq.filterNot(keys.contains)
    val (left, right) = (stored.drop(floating: _*), expected.drop(floating: _*))
    withClue(s"$view EXCEPT ALL <expected>: ")(left.exceptAll(right).count() shouldBe 0L)
    withClue(s"<expected> EXCEPT ALL $view: ")(right.exceptAll(left).count() shouldBe 0L)
    def on(a: String, b: String) = keys.map(k => col(s"$a.`$k`") <=> col(s"$b.`$k`")).reduce(_ && _)
    val joined                   = stored.as("s").join(expected.as("e"), on("s", "e")).join(scale.as("m"), on("s", "m"))
    joined.count() shouldBe expected.count()
    floating.foreach { c =>
      val (s, e) = (col(s"s.`$c`"), col(s"e.`$c`"))
      val close  = s.isNull && e.isNull || s.isNotNull && e.isNotNull && abs(s - e) <= col(s"m.`$c`") * 1e-12
      withClue(s"$view.$c: ")(joined.where(!coalesce(close, lit(false))).count() shouldBe 0L)
    }
  }

  it("refreshes a STRING-grouped DOUBLE sum whose refreshes left other last digits, on a new driver") {
    val (src, view) = ("fsp_natural_src", "fsp_natural")
    val query = s"SELECT event_date, region, COUNT(*) AS n, SUM(value) AS total FROM $src GROUP BY event_date, region"
    sql(
      s"CREATE TABLE $src (id BIGINT, region STRING, value DOUBLE, event_date DATE) USING DELTA " +
        "PARTITIONED BY (event_date, region)"
    )
    // Several files a partition, of values whose sum depends on the order it adds them in.
    def append(cycle: Int): Unit =
      sql(
        s"INSERT INTO $src SELECT /*+ REPARTITION(4) */ id, CONCAT('r', CAST(id % 3 AS STRING)), " +
          "SQRT(CAST(id AS DOUBLE)) * 1000.0 / 7.0 + 1.0E9 / (id + 3), " +
          s"DATE_ADD(DATE'2027-01-01', $cycle - CAST(id % 2 AS INT)) FROM range(${cycle * 1000L}, ${cycle * 1000L + 60})"
      )
    append(1)
    create(view, query)
    (2 to 4).foreach { cycle =>
      append(cycle)
      refresh(view) shouldBe "incremental_executed"
    }
    val rows = s"SELECT event_date, region, n, total FROM $view"
    withClue("the refreshes left no other last digits to prove: ") {
      spark.sql(rows).exceptAll(spark.sql(query)).count() should be > 0L
    }
    append(5)
    ExactTextCdf.forgetProofsForTesting()
    refresh(view) shouldBe "incremental_executed"
    assertCorrect(
      view,
      query,
      Seq("event_date", "region"),
      s"SELECT event_date, region, SUM(ABS(value)) AS total FROM $src GROUP BY event_date, region"
    )

    val location = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.location
    CommandLocalState.withDmlBypass {
      sql(s"UPDATE delta.`$location` SET total = total + 1 WHERE region = 'r0'").collect()
    }
    acknowledgeTarget(view)
    ExactTextCdf.forgetProofsForTesting()
    append(6)
    intercept[AnalysisException](refresh(view)).getMessage should include("historical CDF text cut")
  }

  it("keeps floating proofs for text and grouped subscriptions across nights") {
    val options = "WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"
    sql("CREATE TABLE fsp_saved_src(k STRING, d DATE, v DOUBLE) USING DELTA")
    sql("CREATE TABLE fsp_saved_spans(k STRING, d DATE) USING DELTA")
    sql("INSERT INTO fsp_saved_src VALUES ('a',DATE'2026-01-03',1.5),('a',DATE'2026-01-03',0.25)")
    sql("INSERT INTO fsp_saved_spans VALUES ('a',DATE'2026-01-05')")
    def grouped(read: String) =
      s"""WITH spans AS (SELECT k, d AS hi, date_sub(d,2) AS lo FROM fsp_saved_spans $read),
         |counts AS (SELECT s.k, s.hi, sum(h.v) AS total FROM spans s LEFT JOIN fsp_saved_src h
         |ON s.k=h.k AND s.hi>=h.d AND s.lo<=h.d GROUP BY s.k,s.hi)
         |SELECT k,hi,total FROM counts""".stripMargin
    val queries = Seq(
      (
        "fsp_saved_text",
        s"SELECT k,sum(v) AS total FROM fsp_saved_src $options GROUP BY k",
        "SELECT k,sum(v) AS total FROM fsp_saved_src GROUP BY k"
      ),
      ("fsp_saved_group", grouped(options), grouped(""))
    )
    queries.foreach { case (view, query, _) => create(view, query) }
    (1 to 3).foreach { night =>
      sql("INSERT INTO fsp_saved_src VALUES ('a',DATE'2026-01-03',0.5)")
      ExactTextCdf.forgetProofsForTesting()
      queries.foreach { case (view, _, expected) =>
        refresh(view) shouldBe "incremental_executed"
        assertMvCorrect(view, expected)
        if (night == 3) {
          val held = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
          Seq(ExactTextCdf.ProvenProperty, ExactTextCdf.ClockedGroupRowsProperty)
            .exists(key => held.properties.get(key).exists(_.contains(s"@${held.lastVersion}:"))) shouldBe true
        }
      }
    }
  }

  it("refuses a lost input even when cancellation hides it inside the floating bound") {
    sql("CREATE TABLE fsp_cancel_src (k STRING, v DOUBLE) USING DELTA")
    sql("INSERT INTO fsp_cancel_src VALUES ('a', 1E13), ('a', -1E13), ('a', 0.001), ('a', NULL)")
    val cases = Seq("sum" -> "openivm_nonnull_sum_count_", "avg" -> "openivm_count_total")
    cases.foreach { case (fn, _) =>
      create(s"fsp_cancel_$fn", s"SELECT k, $fn(v) AS total FROM fsp_cancel_src GROUP BY k")
    }
    sql("INSERT INTO fsp_cancel_src VALUES ('b', 1.0)")
    cases.foreach { case (fn, _) => refresh(s"fsp_cancel_$fn") shouldBe "incremental_executed" }
    ExactTextCdf.forgetProofsForTesting()
    sql("INSERT INTO fsp_cancel_src VALUES ('b', 1.5)")
    cases.foreach { case (fn, prefix) =>
      val view = s"fsp_cancel_$fn"
      refresh(view) shouldBe "incremental_executed"
      val location = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.location
      val columns  = spark.read.format("delta").load(location).columns.toSeq
      val count    = columns.find(_.startsWith(prefix)).getOrElse(fail(columns.mkString(", ")))
      CommandLocalState.withDmlBypass {
        sql(s"UPDATE delta.`$location` SET total = 0, `$count` = 2 WHERE k = 'a'").collect()
      }
      acknowledgeTarget(view)
    }
    ExactTextCdf.forgetProofsForTesting()
    sql("INSERT INTO fsp_cancel_src VALUES ('b', 2.0)")
    cases.foreach { case (fn, _) =>
      intercept[AnalysisException](refresh(s"fsp_cancel_$fn")).getMessage should include("historical CDF text cut")
    }
  }
}
