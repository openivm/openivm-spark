package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.types.{DecimalType, DoubleType, LongType}
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, RefreshPolicy}
import org.openivm.spark.compiler.SparkExpressionPrepass
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

import scala.util.matching.Regex

/** A view an earlier build created keeps the CREATE projection that build recorded, and its rows follow it: such a
  * build derived a DECIMAL AVG in DOUBLE (#343), stored DECIMAL products and averages inside sums of aggregates at
  * the types DuckDB gives them (#353, #375), computed sums and differences of different scales a fractional digit
  * short (#388), and summed an AVG of integral values in their own type, which wraps past BIGINT's range (#390). AUTO and INCREMENTAL rebuild the view once with this build's
  * projection and maintain it exactly from then on, INCREMENTAL STRICT refuses before any write and names rebuilds
  * that work. Same-SQL CREATE OR REPLACE follows the current policy. Each such view is put in the state the earlier
  * build left: its recorded projection, a backing table that stores that projection's rows at its types, and a public
  * view that casts them back.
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

  private def seedTyped(src: String): Unit = {
    sql(
      s"CREATE TABLE $src (id INT, g STRING, k INT, x DECIMAL(20,16), a DECIMAL(38,18), b DECIMAL(38,18)) USING DELTA"
    )
    sql(
      s"INSERT INTO $src VALUES (1, 'a', 1, 1.1234567890123457, 1.000000000000000001, 0.333333333333333333), " +
        "(2, 'a', 1, 2.0000000000000001, 2.500000000000000005, 0.5), " +
        "(3, 'b', 2, -7.1234567890123456, 0.000000000000000003, 0.100000000000000007)"
    )
  }

  /** Puts `view` in the state an earlier build left when it recorded `earlier` where this build records `current`:
    * that projection, a backing table that holds its rows at its types, and a public view that casts them to Spark's.
    */
  private def typedByEarlierBuild(view: String, current: String, earlier: String): Unit = {
    val recorded = meta(view).properties(SparkExpressionPrepass.RestoredInitialLoadProperty)
    recorded should include(current)
    val older        = recorded.replace(current, earlier)
    val publicSchema = spark.table(view).schema
    spark.sql(older).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(meta(view).location)
    val restated = meta(view).copy(
      lastVersion = backingVersion(view),
      properties = meta(view).properties + (SparkExpressionPrepass.RestoredInitialLoadProperty -> older)
    )
    MvCatalog.upsert(spark, restated)
    RefreshPolicyTransition.publishView(spark, ident(view), restated, publicSchema)
  }

  private def storedType(view: String, column: String) =
    spark.read.format("delta").load(meta(view).location).schema(column).dataType

  private val negatedSum = ("(CAST((sum(x)) AS DECIMAL(30,16)) * -1)", "(sum(x) * CAST(-1 AS DECIMAL(38,0)))")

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
        val remedy = s"REFRESH MATERIALIZED VIEW `$view` FULL"
        refused.getMessage should include(remedy)
        backingVersion(view) shouldBe version
        meta(view).lastVersion shouldBe recorded

        sql(remedy)
        meta(view).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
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

  it("restates an earlier projection under its current policy and keeps a current one") {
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
    def state(view: String) = (meta(view).properties(MvMetadata.CreateRefreshIdKey), meta(view).location)
    val before              = views.map { case (view, _, _) => view -> (state(view) -> backingVersion(view)) }.toMap

    views.foreach { case (view, policy, query) =>
      if (policy == "INCREMENTAL STRICT") {
        val saved    = meta(view)
        val expected = intercept[AnalysisException](refresh(view))
        val remedy   = s"REFRESH MATERIALIZED VIEW `$view` FULL"
        expected.getMessage should include(RecordedProjection.ErrorClass)
        expected.getMessage should include(remedy)
        Seq(policy, "AUTO").foreach { requested =>
          val failure = intercept[AnalysisException](ddl(view, requested, query, orReplace = true))
          failure.getMessage shouldBe expected.getMessage
          meta(view) shouldBe saved
          backingVersion(view) shouldBe before(view)._2
        }
        sql(remedy)
        meta(view).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
      } else ddl(view, policy, query, orReplace = true)
    }
    earlier.foreach { case (view, _, query) =>
      withClue(s"$view: ") {
        state(view) shouldBe before(view)._1
        backingVersion(view) should be > before(view)._2
        assertMvCorrect(view, query)
        keepsExactAverage(view)
      }
    }
    (state(current._1) -> backingVersion(current._1)) shouldBe before(current._1)

    sql(s"INSERT INTO $src VALUES (7, 'a', 1, 100000000000000.07, 7.5)")
    views.foreach { case (view, _, query) =>
      withClue(s"$view after the replacement: ") {
        refresh(view)._1 shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  it("rebuilds once a view whose backing table an earlier build typed apart from Spark, under AUTO and INCREMENTAL") {
    val src     = "rpt_src"
    val negated = s"SELECT id, g, x * -1 AS z FROM $src"
    seedTyped(src)
    // Each view, the column an earlier build typed as DuckDB does, how this build and that build record it, and the
    // type that build stored it at.
    val earlier = Seq(
      ("rpt_neg", negated, "z", "(x * -1)", "(x * CAST(-1 AS DECIMAL(38,0)))", DecimalType(38, 6)),
      (
        "rpt_int",
        s"SELECT k, COUNT(*) AS n, SUM(x) * -1 AS s FROM $src GROUP BY k",
        "s",
        negatedSum._1,
        negatedSum._2,
        DecimalType(38, 6)
      ),
      (
        "rpt_avg",
        s"SELECT g, COUNT(*) AS n, SUM(a) + AVG(b) AS s FROM $src GROUP BY g",
        "s",
        "(CAST((sum(a)) AS DECIMAL(38,18)) + openivm_decimal_average((sum(b)), (count(b)), 'DECIMAL(38,18)'))",
        "(CAST(sum(a) AS DOUBLE) + CASE WHEN (count(b)) > (0) THEN (CAST(sum(b) AS DOUBLE) / " +
          "CAST(count(b) AS DOUBLE)) ELSE CAST(NULL AS DOUBLE) END)",
        DoubleType
      )
    )
    // Both builds store this column at Spark's type.
    val same = Seq("rpt_sum" -> s"SELECT g, COUNT(*) AS n, SUM(x) AS s FROM $src GROUP BY g")
    // A projection keeps the backing table it starts with under FULL.
    ddl("rpt_neg", "FULL", negated)
    sql("ALTER MATERIALIZED VIEW rpt_neg SET REFRESH POLICY AUTO")
    ddl("rpt_int", "INCREMENTAL", earlier(1)._2)
    ddl("rpt_avg", "AUTO", earlier(2)._2)
    same.foreach { case (view, query) => ddl(view, "AUTO", query) }
    val views = earlier.map(e => e._1 -> e._2) ++ same
    sql(s"INSERT INTO $src VALUES (4, 'b', 2, 3.3333333333333333, 1.5, 0.25)")
    views.foreach { case (view, query) =>
      refresh(view)._1 shouldBe "incremental_executed"
      assertMvCorrect(view, query)
    }
    earlier.foreach { case (view, query, column, current, older, stored) =>
      typedByEarlierBuild(view, current, older)
      storedType(view, column) shouldBe stored
      differsFromSpark(view, query)
    }

    sql(s"INSERT INTO $src VALUES (5, 'a', 1, 0.0000000000000001, 0.000000000000000001, 0.999999999999999999)")
    earlier.foreach { case (view, query, column, _, _, _) =>
      withClue(s"$view: ") {
        refresh(view) shouldBe ("full_refresh_executed" -> RecordedProjection.Reason)
        assertMvCorrect(view, query)
        storedType(view, column) shouldBe spark.table(view).schema(column).dataType
      }
    }
    same.foreach { case (view, query) =>
      refresh(view)._1 shouldBe "incremental_executed"
      assertMvCorrect(view, query)
    }

    sql(s"UPDATE $src SET x = 9.8765432109876543, a = 7.000000000000000007 WHERE id = 2")
    sql(s"DELETE FROM $src WHERE id = 3")
    views.foreach { case (view, query) =>
      withClue(s"$view after the rebuild: ") {
        refresh(view)._1 shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  it(
    "refuses INCREMENTAL STRICT on a view an earlier build typed apart from Spark, then rebuilds it as the error says"
  ) {
    val src     = "rpu_src"
    val negated = s"SELECT id, g, x * -1 AS z FROM $src"
    val grouped = s"SELECT k, COUNT(*) AS n, SUM(x) * -1 AS s FROM $src GROUP BY k"
    seedTyped(src)
    ddl("rpu_neg", "FULL", negated)
    sql("ALTER MATERIALIZED VIEW rpu_neg SET REFRESH POLICY INCREMENTAL STRICT")
    ddl("rpu_int", "INCREMENTAL STRICT", grouped)
    val views = Seq(
      ("rpu_neg", negated, "z", "(x * -1)", "(x * CAST(-1 AS DECIMAL(38,0)))"),
      ("rpu_int", grouped, "s", negatedSum._1, negatedSum._2)
    )
    sql(s"INSERT INTO $src VALUES (4, 'b', 2, 3.3333333333333333, 1.5, 0.25)")
    views.foreach { case (view, query, _, _, _) =>
      refresh(view)._1 shouldBe "incremental_executed"
      assertMvCorrect(view, query)
    }
    views.foreach { case (view, _, _, current, older) => typedByEarlierBuild(view, current, older) }

    sql(s"INSERT INTO $src VALUES (5, 'a', 1, 0.0000000000000001, 0.000000000000000001, 0.999999999999999999)")
    views.foreach { case (view, _, column, _, _) =>
      withClue(s"$view: ") {
        val (version, recorded) = (backingVersion(view), meta(view).lastVersion)
        val refused             = intercept[AnalysisException](refresh(view))
        refused.getMessage should include(RecordedProjection.ErrorClass)
        refused.getMessage should include(s"stores `$column` as DECIMAL(38,6)")
        refused.getMessage should include(s"with REFRESH MATERIALIZED VIEW `$view` FULL")
        backingVersion(view) shouldBe version
        meta(view).lastVersion shouldBe recorded
      }
    }

    sql("ALTER MATERIALIZED VIEW rpu_neg SET REFRESH POLICY AUTO")
    refresh("rpu_neg") shouldBe ("full_refresh_executed" -> RecordedProjection.Reason)
    sql("REFRESH MATERIALIZED VIEW rpu_int FULL")
    meta("rpu_int").refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    views.foreach { case (view, query, column, _, _) =>
      withClue(s"$view after its rebuild: ") {
        assertMvCorrect(view, query)
        storedType(view, column) shouldBe spark.table(view).schema(column).dataType
      }
    }

    sql(s"UPDATE $src SET x = 9.8765432109876543 WHERE id = 2")
    sql(s"DELETE FROM $src WHERE id = 3")
    views.foreach { case (view, query, _, _, _) =>
      withClue(s"$view after its rebuild and a change: ") {
        refresh(view)._1 shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  it(
    "rebuilds once an AVG an earlier build summed in BIGINT under AUTO and INCREMENTAL, and refuses STRICT until then"
  ) {
    val src     = "rpi_src"
    val grouped = s"SELECT g, COUNT(*) AS n, AVG(b) AS m FROM $src GROUP BY g"
    val doubled = s"SELECT g, AVG(b) * 2 AS m FROM $src GROUP BY g"
    val ansi    = spark.conf.get("spark.sql.ansi.enabled")
    // As Fabric runs Spark, where the earlier build's sum wraps past BIGINT's range.
    spark.conf.set("spark.sql.ansi.enabled", "false")
    try {
      sql(s"CREATE TABLE $src (id INT, g STRING, b BIGINT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1, 'a', 9223372036854775807), (2, 'a', 1), (3, 'b', 5)")
      ddl("rpi_auto", "AUTO", grouped)
      ddl("rpi_twice", "INCREMENTAL", doubled)
      ddl("rpi_strict", "INCREMENTAL STRICT", grouped)
      val views = Seq(
        ("rpi_auto", grouped, "openivm_sum_m"),
        ("rpi_twice", doubled, "openivm_sum_avg_CAST_b_AS_DOUBLE"),
        ("rpi_strict", grouped, "openivm_sum_m")
      )
      views.foreach { case (view, query, _) =>
        typedByEarlierBuild(view, "CAST(b AS DOUBLE)", "b")
        differsFromSpark(view, query)
      }
      // The earlier build named the sum of an average inside an expression after its written argument.
      typedByEarlierBuild("rpi_twice", "_CAST_b_AS_DOUBLE", "_b")
      Seq("rpi_auto" -> "openivm_sum_m", "rpi_twice" -> "openivm_sum_avg_b", "rpi_strict" -> "openivm_sum_m").foreach {
        case (view, sum) => storedType(view, sum) shouldBe LongType
      }

      sql(s"INSERT INTO $src VALUES (4, 'b', 9223372036854775807)")
      Seq("rpi_auto", "rpi_twice").foreach { view =>
        withClue(s"$view: ")(refresh(view) shouldBe ("full_refresh_executed" -> RecordedProjection.Reason))
      }
      val (version, recorded) = (backingVersion("rpi_strict"), meta("rpi_strict").lastVersion)
      val refused             = intercept[AnalysisException](refresh("rpi_strict"))
      refused.getMessage should include(RecordedProjection.ErrorClass)
      refused.getMessage should include(
        "keeps the sum `openivm_sum_m` of an AVG in BIGINT where Spark sums it in DOUBLE"
      )
      refused.getMessage should include("with REFRESH MATERIALIZED VIEW `rpi_strict` FULL")
      backingVersion("rpi_strict") shouldBe version
      meta("rpi_strict").lastVersion shouldBe recorded
      sql("ALTER MATERIALIZED VIEW rpi_strict SET REFRESH POLICY AUTO")
      refresh("rpi_strict") shouldBe ("full_refresh_executed" -> RecordedProjection.Reason)
      views.foreach { case (view, query, sum) =>
        withClue(s"$view after its rebuild: ") {
          assertMvCorrect(view, query)
          storedType(view, sum) shouldBe DoubleType
        }
      }

      // Back inside BIGINT's range, where the earlier build's sum would have wrapped back too.
      sql(s"DELETE FROM $src WHERE b = 9223372036854775807")
      views.foreach { case (view, query, _) =>
        withClue(s"$view after its rebuild and a deletion: ") {
          refresh(view)._1 shouldBe "incremental_executed"
          assertMvCorrect(view, query)
        }
      }
    } finally spark.conf.set("spark.sql.ansi.enabled", ansi)
  }

  it("rebuilds once sums of different scales an earlier build stored a digit short, and refuses STRICT until then") {
    val src = "rpm_src"
    sql(s"CREATE TABLE $src (id INT, g STRING, e DECIMAL(20,10), p DECIMAL(18,8)) USING DELTA")
    sql(
      s"INSERT INTO $src VALUES (1, 'x', 0.0000000004, 0.00000004), (2, 'y', 1.2345678901, 1.23456789), " +
        "(3, 'y', 0.0000000002, 0.00000000)"
    )
    val grouped = s"SELECT g, COUNT(*) AS n, SUM(e) - SUM(p) AS u FROM $src GROUP BY g"
    val w       = "(PARTITION BY g ORDER BY id)"
    val window  = s"SELECT g, id, SUM(e) OVER $w - SUM(p) OVER $w AS u FROM $src"
    val sums =
      (
        "(CAST((sum(e)) AS DECIMAL(30,10)) - CAST((sum(p)) AS DECIMAL(28,8)))",
        "(sum(e) - CAST(sum(p) AS DECIMAL(38,10)))"
      )
    val windows = "((window_0) - (window_1))"
    val digit   = DecimalType(38, 9)
    // Each view, its policy and query, how this build and the earlier build record its difference, the type that
    // build stored it at where Spark gives DECIMAL(31,10), and whether its rows differ from Spark's there. An earlier
    // build's window kept the backing table it started with, as a window #398 typed in DOUBLE did.
    val views = Seq(
      ("rpm_auto", "AUTO", grouped, sums._1, sums._2, digit, true),
      (
        "rpm_recompute",
        "INCREMENTAL",
        s"SELECT g, SUM(p) - MAX(e) AS u FROM $src GROUP BY g",
        "(CAST((sum(p)) AS DECIMAL(28,8)) - CAST((max(e)) AS DECIMAL(20,10)))",
        "(CAST(sum(p) AS DECIMAL(38,10)) - max(e))",
        digit,
        true
      ),
      ("rpm_window", "AUTO", window, windows, "(window_0 - CAST(window_1 AS DECIMAL(38,10)))", digit, true),
      ("rpm_double", "AUTO", window, windows, s"CAST($windows AS DOUBLE)", DoubleType, false),
      ("rpm_strict", "INCREMENTAL STRICT", grouped, sums._1, sums._2, digit, true)
    )
    views.foreach { case (view, policy, query, current, _, _, _) =>
      if (current == windows) {
        ddl(view, "FULL", query)
        sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY $policy")
      } else ddl(view, policy, query)
    }
    views.foreach { case (view, _, query, current, older, stored, differs) =>
      withClue(s"$view: ") {
        assertMvCorrect(view, query)
        typedByEarlierBuild(view, current, older)
        storedType(view, "u") shouldBe stored
        if (differs) differsFromSpark(view, query)
      }
    }
    sql(s"INSERT INTO $src VALUES (4, 'x', 0.0000000001, 0.00000001)")
    views.init.foreach { case (view, _, _, _, _, _, _) =>
      withClue(s"$view: ")(refresh(view) shouldBe ("full_refresh_executed" -> RecordedProjection.Reason))
    }
    val (version, recorded) = (backingVersion("rpm_strict"), meta("rpm_strict").lastVersion)
    val refused             = intercept[AnalysisException](refresh("rpm_strict"))
    refused.getMessage should include(RecordedProjection.ErrorClass)
    refused.getMessage should include("stores `u` as DECIMAL(38,9) where Spark gives DECIMAL(31,10)")
    refused.getMessage should include("with REFRESH MATERIALIZED VIEW `rpm_strict` FULL")
    backingVersion("rpm_strict") shouldBe version
    meta("rpm_strict").lastVersion shouldBe recorded
    sql("ALTER MATERIALIZED VIEW rpm_strict SET REFRESH POLICY AUTO")
    refresh("rpm_strict") shouldBe ("full_refresh_executed" -> RecordedProjection.Reason)
    views.foreach { case (view, _, query, _, _, _, _) =>
      withClue(s"$view after its rebuild: ") {
        assertMvCorrect(view, query)
        storedType(view, "u") shouldBe DecimalType(31, 10)
      }
    }

    sql(s"UPDATE $src SET e = e + 0.0000000001 WHERE id = 2")
    sql(s"DELETE FROM $src WHERE id = 1")
    views.foreach { case (view, _, query, _, _, _, _) =>
      withClue(s"$view after its rebuild and a change: ") {
        refresh(view)._1 shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }
}
