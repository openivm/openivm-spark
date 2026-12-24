package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.types.{DecimalType, DoubleType}
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.compiler.SparkExpressionPrepass
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

import scala.util.matching.Regex

/** A view an earlier build created keeps the CREATE projection that build recorded, and its rows follow it: such a
  * build derived a DECIMAL AVG in DOUBLE (#343). AUTO and INCREMENTAL rebuild the view once with this build's
  * projection and maintain it exactly from then on, INCREMENTAL STRICT refuses before any write and names an in-place
  * rebuild that works, and a same-SQL CREATE OR REPLACE rebuilds it (#363). Each such view is put in the state
  * the earlier build left: its recorded projection, a backing table that stores the average as DOUBLE, and a public
  * view that casts it back.
  */
abstract class RecordedProjectionScenarios extends IvmParitySpecBase("recorded-projection") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash         = "0123456789abcdef0123456789abcdef"
  private val ExactAverage = """openivm_decimal_average\((.+?), (.+?), '[^']*'\)""".r

  private def ident(view: String)          = spark.sessionState.sqlParser.parseTableIdentifier(view)
  private def meta(view: String)           = MvCatalog.lookup(spark, ident(view)).get
  private def backingVersion(view: String) = DeltaLog.forTable(spark, new Path(meta(view).location)).update().version

  private def ddl(view: String, policy: String, query: String, orReplace: Boolean = false): Unit =
    sql(
      s"CREATE ${if (orReplace) "OR REPLACE " else ""}MATERIALIZED VIEW $view " +
        s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> row.getAs[String]("reason")
  }

  private def seed(src: String): Unit = {
    sql(s"CREATE TABLE $src (id INT, g STRING, k INT, v DECIMAL(18,2), d DOUBLE) USING DELTA")
    sql(
      s"INSERT INTO $src VALUES (1, 'a', 1, 100000000000000.00, 1.5), (2, 'a', 1, 100000000000000.01, 2.5), " +
        "(3, 'a', 1, 100000000000000.03, 3.25), (4, 'b', 2, 1.00, 4.0), (5, 'b', 2, 2.00, 5.0)"
    )
  }

  /** Puts `view` in the state an earlier build left: a recorded projection that derives each DECIMAL AVG as
    * `CASE WHEN count > 0 THEN CAST(sum AS DOUBLE) / CAST(count AS DOUBLE) ...`, as main recorded it, a backing table
    * that holds that projection's rows with the average as DOUBLE, and a public view over it.
    */
  private def recordedByEarlierBuild(view: String): Unit = {
    val current  = meta(view)
    val recorded = current.properties(SparkExpressionPrepass.RestoredInitialLoadProperty)
    val earlier = ExactAverage.replaceAllIn(
      recorded,
      m =>
        Regex.quoteReplacement(
          s"CASE WHEN (${m.group(2)}) > (0) THEN (CAST(${m.group(1)} AS DOUBLE) / CAST(${m.group(2)} AS DOUBLE)) " +
            "ELSE CAST(NULL AS DOUBLE) END"
        )
    )
    earlier should not be recorded
    val publicSchema = spark.table(view).schema
    spark.sql(earlier).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(current.location)
    val older = current.copy(
      lastVersion = backingVersion(view),
      properties = current.properties + (SparkExpressionPrepass.RestoredInitialLoadProperty -> earlier)
    )
    MvCatalog.upsert(spark, older)
    RefreshPolicyTransition.publishView(spark, ident(view), older, publicSchema)
    spark.read.format("delta").load(current.location).schema("m").dataType shouldBe DoubleType
  }

  private def differsFromSpark(view: String, query: String): Unit = {
    val expected = spark.sql(query)
    val columns  = expected.columns.toSeq
    spark.table(view).select(columns.head, columns.tail: _*).exceptAll(expected).count() should be > 0L
  }

  /** The view stores the average in Spark's AVG type, and records the projection that keeps it exact. */
  private def keepsExactAverage(view: String): Unit = {
    spark.read.format("delta").load(meta(view).location).schema("m").dataType shouldBe DecimalType(22, 6)
    meta(view).properties(SparkExpressionPrepass.RestoredInitialLoadProperty) should include("openivm_decimal_average")
  }

  it("rebuilds once a DECIMAL AVG an earlier build derived in DOUBLE, under AUTO and INCREMENTAL") {
    val src = "rpa_src"
    seed(src)
    val earlier = Seq(
      ("rpa_scalar", "AUTO", s"SELECT COUNT(*) AS n, SUM(v) AS s, AVG(v) AS m FROM $src"),
      ("rpa_text", "AUTO", s"SELECT g, COUNT(*) AS n, SUM(v) AS s, AVG(v) AS m FROM $src GROUP BY g"),
      ("rpa_int", "INCREMENTAL", s"SELECT k, COUNT(*) AS n, AVG(v) AS m FROM $src GROUP BY k")
    )
    // Without a DECIMAL AVG, a view records the same projection on either build.
    val same = Seq(
      ("rpa_sum", "AUTO", s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY g"),
      ("rpa_double", "AUTO", s"SELECT g, COUNT(*) AS n, AVG(d) AS m FROM $src GROUP BY g")
    )
    (earlier ++ same).foreach { case (view, policy, query) => ddl(view, policy, query) }
    sql(s"INSERT INTO $src VALUES (6, 'b', 2, 100000000000000.05, 6.5)")
    (earlier ++ same).foreach { case (view, _, query) =>
      refresh(view)._1 shouldBe "incremental_executed"
      assertMvCorrect(view, query)
    }
    earlier.foreach { case (view, _, query) =>
      recordedByEarlierBuild(view)
      differsFromSpark(view, query)
    }

    sql(s"INSERT INTO $src VALUES (7, 'a', 1, 100000000000000.07, 7.5)")
    earlier.foreach { case (view, _, query) =>
      withClue(s"$view: ") {
        refresh(view) shouldBe ("full_refresh_executed" -> RecordedProjection.Reason)
        assertMvCorrect(view, query)
        keepsExactAverage(view)
      }
    }
    same.foreach { case (view, _, query) =>
      refresh(view)._1 shouldBe "incremental_executed"
      assertMvCorrect(view, query)
    }

    sql(s"UPDATE $src SET v = 100000000000000.11, d = 9.75 WHERE id = 2")
    sql(s"DELETE FROM $src WHERE id = 3")
    (earlier ++ same).foreach { case (view, _, query) =>
      withClue(s"$view after the rebuild: ") {
        refresh(view)._1 shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  it("refuses INCREMENTAL STRICT on a view an earlier build recorded, then rebuilds it in place as the error says") {
    val src = "rps_src"
    seed(src)
    val views = Seq(
      "rps_scalar" -> s"SELECT COUNT(*) AS n, SUM(v) AS s, AVG(v) AS m FROM $src",
      "rps_text"   -> s"SELECT g, COUNT(*) AS n, SUM(v) AS s, AVG(v) AS m FROM $src GROUP BY g"
    )
    views.foreach { case (view, query) => ddl(view, "INCREMENTAL STRICT", query) }
    sql(s"INSERT INTO $src VALUES (6, 'b', 2, 100000000000000.05, 6.5)")
    views.foreach { case (view, _) => refresh(view)._1 shouldBe "incremental_executed" }
    views.foreach { case (view, _) => recordedByEarlierBuild(view) }

    sql(s"INSERT INTO $src VALUES (7, 'a', 1, 100000000000000.07, 7.5)")
    views.foreach { case (view, query) =>
      withClue(s"$view: ") {
        val (version, recorded) = (backingVersion(view), meta(view).lastVersion)
        val refused             = intercept[AnalysisException](refresh(view))
        refused.getMessage should include(RecordedProjection.ErrorClass)
        refused.getMessage should include("SET REFRESH POLICY FULL")
        refused.getMessage should include("SET REFRESH POLICY INCREMENTAL STRICT")
        backingVersion(view) shouldBe version
        meta(view).lastVersion shouldBe recorded

        sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY FULL")
        sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT")
        assertMvCorrect(view, query)
        keepsExactAverage(view)
      }
    }

    sql(s"UPDATE $src SET v = 100000000000000.11 WHERE id = 2")
    views.foreach { case (view, query) =>
      withClue(s"$view after the rebuild: ") {
        refresh(view)._1 shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  it("rebuilds a view an earlier build recorded on a same-SQL CREATE OR REPLACE, and keeps a current one") {
    val src = "rpr_src"
    seed(src)
    val earlier = Seq(
      ("rpr_text", "AUTO", s"SELECT g, COUNT(*) AS n, SUM(v) AS s, AVG(v) AS m FROM $src GROUP BY g"),
      ("rpr_scalar", "INCREMENTAL STRICT", s"SELECT COUNT(*) AS n, SUM(v) AS s, AVG(v) AS m FROM $src")
    )
    val current = ("rpr_current", "AUTO", s"SELECT g, COUNT(*) AS n, AVG(v) AS m FROM $src GROUP BY g")
    val views   = earlier :+ current
    views.foreach { case (view, policy, query) => ddl(view, policy, query) }
    sql(s"INSERT INTO $src VALUES (6, 'b', 2, 100000000000000.05, 6.5)")
    views.foreach { case (view, _, _) => refresh(view)._1 shouldBe "incremental_executed" }
    earlier.foreach { case (view, _, _) => recordedByEarlierBuild(view) }
    val created = views.map { case (view, _, _) => view -> meta(view).properties(MvMetadata.CreateRefreshIdKey) }.toMap

    views.foreach { case (view, policy, query) => ddl(view, policy, query, orReplace = true) }
    earlier.foreach { case (view, _, query) =>
      withClue(s"$view: ") {
        meta(view).properties(MvMetadata.CreateRefreshIdKey) should not be created(view)
        assertMvCorrect(view, query)
        keepsExactAverage(view)
      }
    }
    meta(current._1).properties(MvMetadata.CreateRefreshIdKey) shouldBe created(current._1)

    sql(s"INSERT INTO $src VALUES (7, 'a', 1, 100000000000000.07, 7.5)")
    views.foreach { case (view, _, query) =>
      withClue(s"$view after the replacement: ") {
        refresh(view)._1 shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }
}
