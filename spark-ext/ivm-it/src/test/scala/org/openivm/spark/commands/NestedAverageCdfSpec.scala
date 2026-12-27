package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.types.{DecimalType, DoubleType}
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshPolicy}
import org.openivm.spark.compiler.SparkExpressionPrepass
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A value of a view's rows that computes over an `AVG` of a DECIMAL column without being one, such as
  * `ROUND(AVG(x), 2)`, applies its function to Spark's exact average, at CREATE and after every refresh, and the view
  * stores it at Spark's type (#497).
  */
class NestedAverageCdfSpec extends IvmParitySpecBase("nested-average") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "4a6c8e0b2d4f6a8c0e2b4d6f8a0c2e4b"

  private def ident(view: String) = spark.sessionState.sqlParser.parseTableIdentifier(view)
  private def meta(view: String)  = MvCatalog.lookup(spark, ident(view)).get
  private def storedType(view: String, column: String) =
    spark.read.format("delta").load(meta(view).location).schema(column).dataType

  private def ddl(view: String, policy: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    ).collect()

  private def refresh(view: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> row.getAs[String]("reason")
  }

  // Group `a` averages exactly 0.025, which its DOUBLE derivation 0.024999999999999998 rounds down to 0.02 and compares
  // below 0.025; group `b` averages 3333333333.333333, which DOUBLE derives as 3333333333.333334. The insert adds a
  // group `c` like `a` and moves `b` to 1666666666.698333; the delete moves it back.
  private def seed(src: String): Unit = {
    sql(s"CREATE TABLE $src (id INT, g STRING, x DECIMAL(12,2)) USING DELTA")
    sql(
      s"INSERT INTO $src VALUES (1, 'a', 0.00), (2, 'a', 0.00), (3, 'a', 0.00), (4, 'a', 0.05), (5, 'a', 0.05), " +
        "(6, 'a', 0.05), (7, 'b', 0.00), (8, 'b', 0.01), (9, 'b', 9999999999.99)"
    )
  }

  private def insert(src: String): Unit =
    sql(
      s"INSERT INTO $src VALUES (10, 'c', 0.00), (11, 'c', 0.00), (12, 'c', 0.00), (13, 'c', 0.05), (14, 'c', 0.05), " +
        "(15, 'c', 0.05), (16, 'b', 0.00), (17, 'b', 0.00), (18, 'b', 0.19)"
    )

  private def delete(src: String): Unit = sql(s"DELETE FROM $src WHERE id IN (16, 17, 18)")

  /** The view stores each of `values` at the type Spark gives it, publishes the definition's types and holds its rows. */
  private def exact(view: String, query: String, values: Seq[String]): Unit =
    withClue(s"$view: ") {
      val expected = spark.sql(query).schema
      values.foreach(column => storedType(view, column) shouldBe expected(column).dataType)
      spark.table(view).schema.map(f => f.name -> f.dataType) shouldBe expected.map(f => f.name -> f.dataType)
      assertMvCorrect(view, query)
    }

  /** Each view, created over the seeded rows, stays exact through an insert and a delete, each one incremental refresh. */
  private def maintains(src: String, views: Seq[(String, String, Seq[String])]): Unit = {
    seed(src)
    views.foreach { case (view, query, _) => ddl(view, "INCREMENTAL STRICT", query) }
    views.foreach { case (view, query, values) => exact(view, query, values) }
    Seq(insert _, delete _).foreach { change =>
      change(src)
      views.foreach { case (view, query, values) =>
        withClue(s"$view: ")(refresh(view)._1 shouldBe "incremental_executed")
        exact(view, query, values)
      }
    }
  }

  it("keeps ROUND and CAST of a DECIMAL AVG exact") {
    maintains(
      "nav_rc_src",
      Seq(
        ("nav_round", "SELECT g, ROUND(AVG(x), 2) AS r FROM nav_rc_src GROUP BY g", Seq("r")),
        ("nav_cast", "SELECT g, CAST(AVG(x) AS DECIMAL(18,2)) AS c FROM nav_rc_src GROUP BY g", Seq("c"))
      )
    )
  }

  it("keeps COALESCE and CASE of a DECIMAL AVG exact") {
    maintains(
      "nav_cc_src",
      Seq(
        ("nav_coalesce", "SELECT g, COALESCE(AVG(x), 0) AS c FROM nav_cc_src GROUP BY g", Seq("c")),
        ("nav_case", "SELECT g, CASE WHEN AVG(x) >= 0.025 THEN 1 ELSE 0 END AS f FROM nav_cc_src GROUP BY g", Seq("f"))
      )
    )
  }

  it("keeps values of every type over a DECIMAL AVG exact, arithmetic over a call included") {
    // `nav_narrow` also averages an integer in DOUBLE, so its recorded projection derives an average in DOUBLE and a
    // refresh recompiles it once a session to check it; this build records that same projection, so none rebuilds it.
    // LEAST keeps group `b`'s value within SMALLINT: under ANSI mode, Spark refuses a cast that overflows.
    maintains(
      "nav_ty_src",
      Seq(
        (
          "nav_types",
          "SELECT g, IF(AVG(x) >= 0.025, 'high', 'low') AS t, AVG(x) >= 0.025 AS b, " +
            "CAST(ROUND(AVG(x), 2) * 100 AS BIGINT) AS p, ROUND(AVG(x), 2) * 100 AS q FROM nav_ty_src GROUP BY g",
          Seq("t", "b", "p", "q")
        ),
        (
          "nav_narrow",
          "SELECT g, CAST(LEAST(ROUND(AVG(x), 2) * 100, 30000) AS SMALLINT) AS s, " +
            "CAST(ROUND(AVG(x), 2) AS FLOAT) AS r, CAST(AVG(x) AS FLOAT) AS a, ROUND(AVG(x), 2) AS w, AVG(id) AS d " +
            "FROM nav_ty_src GROUP BY g",
          Seq("s", "r", "a", "w", "d")
        )
      )
    )
  }

  it("keeps a wrapped AVG beside a plain AVG of its column exact from CREATE on") {
    maintains(
      "nav_with_src",
      Seq(("nav_with", "SELECT g, AVG(x) AS m, ROUND(AVG(x), 2) AS r FROM nav_with_src GROUP BY g", Seq("m", "r")))
    )
  }

  it("keeps a wrapped AVG of a common table expression exact") {
    maintains(
      "nav_cte_src",
      Seq(
        (
          "nav_cte",
          "WITH per AS (SELECT g, ROUND(AVG(x), 2) AS r, COUNT(*) AS n FROM nav_cte_src GROUP BY g) " +
            "SELECT g, r, n FROM per",
          Seq("r")
        )
      )
    )
  }

  it("keeps a wrapped AVG exact in views that order or limit their rows by output names") {
    maintains(
      "nav_top_src",
      Seq(
        ("nav_top", "SELECT g, ROUND(AVG(x), 2) AS r FROM nav_top_src GROUP BY g ORDER BY r DESC, g LIMIT 2", Seq("r")),
        ("nav_ordered", "SELECT g, CAST(AVG(x) AS DECIMAL(18,2)) AS c FROM nav_top_src GROUP BY g ORDER BY g", Seq("c"))
      )
    )
  }

  it("keeps wrapped AVGs exact without GROUP BY") {
    sql("CREATE TABLE nav_all_src (id INT, x DECIMAL(12,2)) USING DELTA")
    sql("INSERT INTO nav_all_src VALUES (1, 0.00), (2, 0.00), (3, 0.00), (4, 0.05), (5, 0.05), (6, 0.05)")
    val query = "SELECT ROUND(AVG(x), 2) AS r, CASE WHEN AVG(x) >= 0.025 THEN 1 ELSE 0 END AS f FROM nav_all_src"
    ddl("nav_all", "INCREMENTAL STRICT", query)
    exact("nav_all", query, Seq("r", "f"))
    sql("INSERT INTO nav_all_src VALUES (7, 0.00), (8, 0.00), (9, 0.00), (10, 0.05), (11, 0.05), (12, 0.05)")
    refresh("nav_all")._1 shouldBe "incremental_executed"
    exact("nav_all", query, Seq("r", "f"))
    sql("DELETE FROM nav_all_src WHERE id IN (1, 4)")
    refresh("nav_all")._1 shouldBe "incremental_executed"
    exact("nav_all", query, Seq("r", "f"))
  }

  /** Puts `view` in the state an earlier build left: each wrapped AVG applied to its DOUBLE derivation. */
  private def earlierBuild(view: String): Unit = {
    val derived = "openivm_decimal_average((sum(x)), (count(x)), 'DECIMAL(12,2)')"
    val inDouble =
      "CASE WHEN (count(x)) > (0) THEN (CAST(sum(x) AS DOUBLE) / CAST(count(x) AS DOUBLE)) ELSE CAST(NULL AS DOUBLE) END"
    val recorded = meta(view).properties(SparkExpressionPrepass.RestoredInitialLoadProperty)
    val older    = recorded.replace(derived, inDouble)
    older should not be recorded
    val publicSchema = spark.table(view).schema
    spark.sql(older).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(meta(view).location)
    val restated = meta(view).copy(
      lastVersion = DeltaLog.forTable(spark, new Path(meta(view).location)).update().version,
      properties = meta(view).properties + (SparkExpressionPrepass.RestoredInitialLoadProperty -> older)
    )
    MvCatalog.upsert(spark, restated)
    RefreshPolicyTransition.publishView(spark, ident(view), restated, publicSchema)
  }

  it("rebuilds once, under AUTO, a view an earlier build left with a wrapped AVG in DOUBLE") {
    val cast  = "SELECT g, CAST(AVG(x) AS DECIMAL(18,2)) AS c FROM nav_up_src GROUP BY g"
    val round = "SELECT g, ROUND(AVG(x), 2) AS r FROM nav_up_src GROUP BY g"
    seed("nav_up_src")
    ddl("nav_up_cast", "AUTO", cast)
    ddl("nav_up_round", "AUTO", round)
    earlierBuild("nav_up_cast")
    earlierBuild("nav_up_round")
    // The cast stores the type Spark gives it either way; only the recorded projection tells the views apart.
    storedType("nav_up_cast", "c") shouldBe DecimalType(18, 2)
    storedType("nav_up_round", "r") shouldBe DoubleType
    insert("nav_up_src")
    Seq("nav_up_cast" -> cast, "nav_up_round" -> round).foreach { case (view, query) =>
      withClue(s"$view: ")(refresh(view) shouldBe ("full_refresh_executed" -> RecordedProjection.Reason))
      exact(view, query, Seq(spark.sql(query).schema.fieldNames.last))
    }
    delete("nav_up_src")
    Seq("nav_up_cast" -> cast, "nav_up_round" -> round).foreach { case (view, query) =>
      withClue(s"$view: ")(refresh(view)._1 shouldBe "incremental_executed")
      exact(view, query, Seq(spark.sql(query).schema.fieldNames.last))
    }
  }

  it("refuses INCREMENTAL STRICT on such a view until REFRESH ... FULL rebuilds it in place") {
    val query = "SELECT g, CASE WHEN AVG(x) >= 0.025 THEN 1 ELSE 0 END AS f FROM nav_st_src GROUP BY g"
    seed("nav_st_src")
    ddl("nav_st", "INCREMENTAL STRICT", query)
    earlierBuild("nav_st")
    insert("nav_st_src")
    val refused = intercept[AnalysisException](refresh("nav_st")).getMessage
    refused should include(RecordedProjection.ErrorClass)
    refused should include("REFRESH MATERIALIZED VIEW `nav_st` FULL")
    sql("REFRESH MATERIALIZED VIEW `nav_st` FULL").collect()
    meta("nav_st").refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    exact("nav_st", query, Seq("f"))
    delete("nav_st_src")
    refresh("nav_st")._1 shouldBe "incremental_executed"
    exact("nav_st", query, Seq("f"))
  }
}
