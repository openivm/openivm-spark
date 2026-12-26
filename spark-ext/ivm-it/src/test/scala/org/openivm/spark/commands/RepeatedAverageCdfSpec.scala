package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.types.{DecimalType, DoubleType}
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshPolicy}
import org.openivm.spark.compiler.SparkExpressionPrepass
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A further `AVG` of a DECIMAL column shares the hidden sum and count of the first, and a refresh statement can compute
  * an average once and rename it into its column, as a view over a common table expression does. Each such average is
  * stored and published at Spark's `AVG` type, and stays exact at CREATE and after every refresh (#496).
  */
class RepeatedAverageCdfSpec extends IvmParitySpecBase("repeated-average") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash    = "2c4e6a8b0d1f3a5c7e9b1d3f5a7c9e1b"
  private val Average = DecimalType(16, 6)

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

  // Averages of 16 significant digits whose DOUBLE derivation rounds the last one the other way: 3333333333.333333 for
  // `a`, 1666666666.698333 once the insert adds to it, and 3333333333.996667 for `b`.
  private def seed(src: String): Unit = {
    sql(s"CREATE TABLE $src (id INT, g STRING, x DECIMAL(12,2)) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'a', 0.00), (2, 'a', 0.01), (3, 'a', 9999999999.99)")
  }

  private def insert(src: String): Unit =
    sql(
      s"INSERT INTO $src VALUES (4, 'a', 0.00), (5, 'a', 0.00), (6, 'a', 0.19), (7, 'b', 1.00), (8, 'b', 1.00), " +
        "(9, 'b', 9999999999.99)"
    )

  private def delete(src: String): Unit = sql(s"DELETE FROM $src WHERE id IN (4, 5, 6)")

  /** The view stores each of `averages` at Spark's `AVG` type, publishes the definition's types and holds its rows. */
  private def exact(view: String, query: String, averages: Seq[String]): Unit =
    withClue(s"$view: ") {
      averages.foreach(column => storedType(view, column) shouldBe Average)
      spark.table(view).schema.map(f => f.name -> f.dataType) shouldBe
        spark.sql(query).schema.map(f => f.name -> f.dataType)
      assertMvCorrect(view, query)
    }

  /** Each view, created over the seeded rows, stays exact through an insert and a delete, each one incremental refresh. */
  private def maintains(src: String, views: Seq[(String, String, Seq[String])]): Unit = {
    seed(src)
    views.foreach { case (view, query, _) => ddl(view, "INCREMENTAL STRICT", query) }
    views.foreach { case (view, query, averages) => exact(view, query, averages) }
    Seq(insert _, delete _).foreach { change =>
      change(src)
      views.foreach { case (view, query, averages) =>
        withClue(s"$view: ")(refresh(view)._1 shouldBe "incremental_executed")
        exact(view, query, averages)
      }
    }
  }

  it("keeps a second and a third AVG of one DECIMAL column exact") {
    maintains(
      "rav_rep_src",
      Seq(
        ("rav_twice", "SELECT g, AVG(x) AS m, AVG(x) AS m2 FROM rav_rep_src GROUP BY g", Seq("m", "m2")),
        (
          "rav_thrice",
          "SELECT g, AVG(x) AS m, AVG(x) AS m2, AVG(x) AS m3 FROM rav_rep_src GROUP BY g",
          Seq("m", "m2", "m3")
        )
      )
    )
  }

  it("keeps AVGs exact beside a SUM or COUNT of their column") {
    maintains(
      "rav_agg_src",
      Seq(
        ("rav_sum", "SELECT g, SUM(x) AS s, AVG(x) AS m, AVG(x) AS m2 FROM rav_agg_src GROUP BY g", Seq("m", "m2")),
        (
          "rav_count",
          "SELECT g, COUNT(x) AS c, COUNT(*) AS n, AVG(x) AS m, AVG(x) AS m2 FROM rav_agg_src GROUP BY g",
          Seq("m", "m2")
        ),
        ("rav_both", "SELECT g, SUM(x) AS s, COUNT(x) AS c, AVG(x) AS m FROM rav_agg_src GROUP BY g", Seq("m"))
      )
    )
  }

  it("keeps two AVGs of one DECIMAL column exact without GROUP BY") {
    maintains("rav_all_src", Seq(("rav_all", "SELECT AVG(x) AS m, AVG(x) AS m2 FROM rav_all_src", Seq("m", "m2"))))
  }

  it("keeps the AVGs of a common table expression exact, the first one included") {
    maintains(
      "rav_cte_src",
      Seq(
        (
          "rav_cte",
          "WITH per AS (SELECT g, AVG(x) AS m, AVG(x) AS m2 FROM rav_cte_src GROUP BY g) SELECT g, m, m2 FROM per",
          Seq("m", "m2")
        ),
        (
          "rav_cte_one",
          "WITH per AS (SELECT g, AVG(x) AS m, COUNT(*) AS n FROM rav_cte_src GROUP BY g) SELECT g, m, n FROM per",
          Seq("m")
        )
      )
    )
  }

  /** Puts `view` in the state an earlier build left: its further AVG `column` derived and stored in DOUBLE. */
  private def earlierBuild(view: String, column: String): Unit = {
    val derived = "openivm_decimal_average(sum(x), count(x), 'DECIMAL(12,2)')"
    val inDouble =
      "CASE WHEN (count(x)) > (0) THEN (CAST(sum(x) AS DOUBLE) / CAST(count(x) AS DOUBLE)) ELSE CAST(NULL AS DOUBLE) END"
    val recorded = meta(view).properties(SparkExpressionPrepass.RestoredInitialLoadProperty)
    val older    = recorded.replace(s"$derived AS $column", s"$inDouble AS $column")
    older should not be recorded
    val publicSchema = spark.table(view).schema
    spark.sql(older).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(meta(view).location)
    val restated = meta(view).copy(
      lastVersion = DeltaLog.forTable(spark, new Path(meta(view).location)).update().version,
      properties = meta(view).properties + (SparkExpressionPrepass.RestoredInitialLoadProperty -> older)
    )
    MvCatalog.upsert(spark, restated)
    RefreshPolicyTransition.publishView(spark, ident(view), restated, publicSchema)
    storedType(view, column) shouldBe DoubleType
  }

  it("rebuilds once, under AUTO, a view an earlier build left with a further AVG in DOUBLE") {
    val query = "SELECT g, AVG(x) AS m, AVG(x) AS m2 FROM rav_up_src GROUP BY g"
    seed("rav_up_src")
    ddl("rav_up", "AUTO", query)
    earlierBuild("rav_up", "m2")
    insert("rav_up_src")
    refresh("rav_up") shouldBe ("full_refresh_executed" -> RecordedProjection.Reason)
    exact("rav_up", query, Seq("m", "m2"))
    delete("rav_up_src")
    refresh("rav_up")._1 shouldBe "incremental_executed"
    exact("rav_up", query, Seq("m", "m2"))
  }

  it("refuses INCREMENTAL STRICT on such a view until REFRESH ... FULL rebuilds it in place") {
    val query = "SELECT g, AVG(x) AS m, AVG(x) AS m2 FROM rav_st_src GROUP BY g"
    seed("rav_st_src")
    ddl("rav_st", "INCREMENTAL STRICT", query)
    earlierBuild("rav_st", "m2")
    insert("rav_st_src")
    val refused = intercept[AnalysisException](refresh("rav_st")).getMessage
    refused should include(RecordedProjection.ErrorClass)
    refused should include("REFRESH MATERIALIZED VIEW `rav_st` FULL")
    sql("REFRESH MATERIALIZED VIEW `rav_st` FULL").collect()
    meta("rav_st").refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    exact("rav_st", query, Seq("m", "m2"))
    delete("rav_st_src")
    refresh("rav_st")._1 shouldBe "incremental_executed"
    exact("rav_st", query, Seq("m", "m2"))
  }
}
