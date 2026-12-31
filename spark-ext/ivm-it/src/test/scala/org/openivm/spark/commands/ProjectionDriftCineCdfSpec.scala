package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.{DataType, DecimalType, LongType}
import org.openivm.spark.common.{FeatureGate, MvCatalog, PublicOutputNames, RefreshPolicy}
import org.openivm.spark.compiler.SparkExpressionPrepass
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Views an earlier build created, whose backing tables store a column at another type than this build's projection
  * gives it, as builds before #480 stored `seq - ROW_NUMBER()` in BIGINT and builds before #388 stored a DECIMAL
  * difference of different scales a digit short. Every refresh of such an INCREMENTAL STRICT view refuses and names
  * REFRESH ... FULL, which a CREATE IF NOT EXISTS that restates the view runs once, in place, keeping its policy, and the
  * STRICT views that read it keep refreshing exactly. One no refresh can rebuild in place is refused there, naming DROP.
  */
class ProjectionDriftCineCdfSpec extends IvmParitySpecBase("projection-drift-cine") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash   = "0123456789abcdef0123456789abcdef"
  private val strict = "INCREMENTAL STRICT"
  private val streak = "seq - ROW_NUMBER() OVER (PARTITION BY a, b ORDER BY seq, STRUCT(*))"
  // Every hidden sum of an AVG that a view's table stores.
  private val hiddenSums = "openivm_sum_*"

  private def ident(view: String)          = spark.sessionState.sqlParser.parseTableIdentifier(view)
  private def meta(view: String)           = MvCatalog.lookup(spark, ident(view)).get
  private def backing(view: String)        = DeltaLog.forTable(spark, new Path(meta(view).location)).update()
  private def backingVersion(view: String) = backing(view).version

  // A CREATE IF NOT EXISTS that restates the view, with the query hash it records.
  private def cine(view: String, query: String, policy: String = strict, digest: String = hash): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES " +
        s"('${MaterializedViewLifecycle.QueryHashKey}'='$digest') REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> row.getAs[String]("reason")
  }

  private def seed(src: String): Unit = {
    sql(s"CREATE TABLE $src (a STRING, b STRING, seq INT, v INT, e DECIMAL(20,10), p DECIMAL(18,8)) USING DELTA")
    sql(
      s"INSERT INTO $src VALUES ('x','p',1,10,0.0000000004,0.00000004), ('x','p',2,11,1.2345678901,1.23456789), " +
        "('x','p',4,12,0.0000000002,0.00000000), ('x','q',1,13,2.5000000001,0.00000001), " +
        "('y','p',3,14,-3.0000000005,0.50000000)"
    )
  }

  /** Each column of the definition as `(name, Spark's type, the public view's, the stored one)`. */
  private def types(view: String, query: String): Seq[(String, DataType, DataType, DataType)] = {
    val stored = backing(view).schema
    val public = spark.table(view).schema
    val names  = PublicOutputNames.of(meta(view).properties)
    spark.sql(query).schema.fields.toSeq.map { f =>
      (f.name, f.dataType, public(f.name).dataType, stored(names.physical(f.name)).dataType)
    }
  }

  private def typedAsDefined(view: String, query: String): Unit =
    withClue(s"$view: ")(types(view, query).foreach { case (column, defined, public, stored) =>
      (column, public, stored) shouldBe ((column, defined, defined))
    })

  /** Leaves `view` as an earlier build did: its table stores each of `columns` at the type it names, rounding a DECIMAL
    * to that scale, and its public view casts them back to Spark's.
    */
  private def storedByEarlierBuild(view: String, columns: Map[String, DataType]): Unit = {
    val current = meta(view)
    val visible = spark.table(view).schema
    columns
      .foldLeft(spark.read.format("delta").load(current.location)) { case (rows, (column, typed)) =>
        rows.withColumn(column, col(column).cast(typed))
      }
      .write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
      .save(current.location)
    val older = current.copy(lastVersion = backingVersion(view))
    MvCatalog.upsert(spark, older)
    RefreshPolicyTransition.publishView(spark, ident(view), older, visible)
    columns.foreach { case (column, typed) => backing(view).schema(column).dataType shouldBe typed }
    RecordedProjection.rederived(spark, ident(view), meta(view)) should not be empty
  }

  /** The refresh that rebuilt `view` with this build's projection, from the refresh profile. */
  private def rebuilds(view: String): Seq[String] =
    sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .filter { r =>
        r.getAs[String]("view_name").endsWith(view) && r.getAs[String]("step_name") == "total_refresh" &&
        Option(r.getAs[String]("detail")).exists(_.contains("outcome=full_refresh_executed"))
      }
      .map(_.getAs[String]("refresh_id"))
      .toSeq
      .distinct

  private val changes = Seq(
    "INSERT INTO pdc_runs VALUES ('x','p',3,15,0.0000000001,0.00000001), ('y','p',4,16,1.0000000001,0.00000002)",
    "UPDATE pdc_runs SET seq = 5, e = e + 0.0000000001 WHERE a = 'x' AND b = 'p' AND seq = 1",
    "DELETE FROM pdc_runs WHERE b = 'q'"
  )

  it(
    "rebuilds once, at CREATE IF NOT EXISTS, STRICT views an earlier build typed apart, and their readers stay exact"
  ) {
    seed("pdc_runs")
    // Each upstream view, its query, the columns an earlier build stored at another type, and a STRICT reader of it.
    // An earlier build stored `seq - ROW_NUMBER()` and `RANK() + 1` in BIGINT (#480), a ranking-fed join key as
    // production's regression episodes do, and kept a CAST of a ROW_NUMBER to INT as INT, which is no drift.
    val views = Seq(
      (
        "pdc_streak",
        s"""WITH runs AS (SELECT a, b, seq, e - p AS d, $streak AS grp FROM pdc_runs)
           |SELECT a, b, grp, COUNT(*) AS n, MIN(seq) AS `first-seq`, SUM(d) AS u FROM runs
           |GROUP BY a, b, grp""".stripMargin,
        Map[String, DataType]("grp" -> LongType, "u" -> DecimalType(38, 9)),
        "pdc_streak_r",
        "SELECT a, grp, n, u FROM pdc_streak WHERE n > 0"
      ),
      (
        "pdc_episode",
        s"""WITH runs AS (SELECT a, b, seq, v, $streak AS grp FROM pdc_runs),
           |episodes AS (SELECT a, b, grp, MIN(seq) AS first_seq, COUNT(*) AS len FROM runs GROUP BY a, b, grp)
           |SELECT r.a, r.b, r.grp, r.seq, e.first_seq AS `episode-start`, e.len,
           |  ROW_NUMBER() OVER (PARTITION BY r.a, r.b, r.grp ORDER BY r.seq, STRUCT(*)) AS pos,
           |  RANK() OVER (PARTITION BY r.a, r.b, r.grp ORDER BY r.seq) + 1 AS rk
           |FROM runs r JOIN episodes e ON r.a = e.a AND r.b = e.b AND r.grp = e.grp""".stripMargin,
        Map[String, DataType]("grp" -> LongType, "rk" -> LongType),
        "pdc_episode_r",
        "SELECT a, grp, COUNT(*) AS rows_in, MAX(pos) AS last_pos, MIN(rk) AS first_rk FROM pdc_episode GROUP BY a, grp"
      ),
      (
        "pdc_keyed",
        "SELECT CAST(ROW_NUMBER() OVER (PARTITION BY a ORDER BY seq, b, STRUCT(*)) AS INT) AS sk, a, b, seq, " +
          "v AS `v-val` FROM pdc_runs",
        Map.empty[String, DataType],
        "pdc_keyed_r",
        "SELECT a, sk, seq FROM pdc_keyed WHERE sk <= 2"
      ),
      // A column its view derives from hidden columns: builds before #390 kept an AVG's hidden sum in BIGINT.
      (
        "pdc_avg",
        "SELECT a, b, AVG(v) AS mean, COUNT(*) AS n FROM pdc_runs GROUP BY a, b",
        Map[String, DataType](hiddenSums -> LongType),
        "pdc_avg_r",
        "SELECT a, mean FROM pdc_avg WHERE n > 0"
      )
    )
    def restateAndRefresh(round: String): Unit = views.foreach { case (view, query, _, reader, readerQuery) =>
      withClue(s"$view, $round: ") {
        cine(view, query)
        refresh(view)
        cine(reader, readerQuery)
        refresh(reader)
        typedAsDefined(view, query)
        assertMvCorrect(view, query)
        assertMvCorrect(reader, readerQuery)
      }
    }
    restateAndRefresh("created")
    views.foreach { case (view, _, columns, _, _) =>
      val stored = columns.toSeq.flatMap {
        case (`hiddenSums`, typed) =>
          backing(view).schema.fieldNames.toSeq.filter(_.startsWith("openivm_sum_")).map(_ -> typed)
        case column => Seq(column)
      }
      if (stored.nonEmpty) storedByEarlierBuild(view, stored.toMap)
    }

    changes.zipWithIndex.foreach { case (change, round) =>
      sql(change)
      views.foreach { case (view, query, columns, reader, readerQuery) =>
        withClue(s"$view after $change: ") {
          val (before, drifted) = (backingVersion(view), columns.nonEmpty)
          cine(view, query)
          meta(view).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
          typedAsDefined(view, query)
          // Exactly once: the first restatement rebuilds a drifted view, and later ones leave its table alone.
          if (round == 0 && drifted) backingVersion(view) should be > before else backingVersion(view) shouldBe before
          rebuilds(view) should have size (if (drifted) 1 else 0)
          // The UPDATE changes only seq and e, neither of which contributes to AVG(v) or COUNT(*).
          val untouched = view == "pdc_avg" && round == 1
          if (untouched) {
            refresh(view)._1 shouldBe "runtime_empty_delta_skip"
            backingVersion(view) shouldBe before
          } else if (round > 0 || !drifted) refresh(view)._1 shouldBe "incremental_executed"
          else refresh(view)
          assertMvCorrect(view, query)
          val readerBefore = backingVersion(reader)
          cine(reader, readerQuery)
          if (untouched) {
            refresh(reader)._1 shouldBe "no_pending_deltas"
            backingVersion(reader) shouldBe readerBefore
          } else refresh(reader)._1 shouldBe "incremental_executed"
          assertMvCorrect(reader, readerQuery)
        }
      }
    }
    views.foreach { case (view, _, columns, reader, _) =>
      withClue(s"$view: ") {
        if (columns.nonEmpty) {
          val id       = rebuilds(view).head
          val recorded = new ObjectMapper().readTree(RefreshEvidence.evidence(spark, view, id))
          (
            recorded.path("outcome").asText(),
            recorded.path("reason").asText(),
            recorded.path("policy").asText()
          ) shouldBe
            (("full_refresh_executed", RecordedProjection.Reason, strict))
          sql(s"VERIFY MATERIALIZED VIEW $view AT REFRESH '$id'").head().getAs[String]("status") shouldBe "PASS"
        }
        sql(s"VERIFY MATERIALIZED VIEW $view").head().getAs[String]("status") shouldBe "PASS"
        sql(s"VERIFY MATERIALIZED VIEW $reader").head().getAs[String]("status") shouldBe "PASS"
      }
    }
  }

  it("refuses at CREATE IF NOT EXISTS, before anything changes, a view no refresh can rebuild in place, naming DROP") {
    sql("CREATE TABLE pdc_x_src (id INT, g STRING, x DECIMAL(20,16)) USING DELTA")
    sql("INSERT INTO pdc_x_src VALUES (1, 'a', 1.1234567890123457), (2, 'a', 2.0000000000000001), (3, 'b', 0.5)")
    val query = "SELECT g, COUNT(*) AS n, SUM(x) * -1 AS s FROM pdc_x_src GROUP BY g"
    cine("pdc_x", query)
    cine("pdc_x_r", "SELECT g, n, s FROM pdc_x")
    // The earlier build stored the negation in DECIMAL(38,6) and a column this build's projection doesn't write, which a
    // constraint names, so no refresh can rewrite the table in place.
    val (current, earlier) = ("(CAST((sum(x)) AS DECIMAL(30,16)) * -1)", "(sum(x) * CAST(-1 AS DECIMAL(38,0)))")
    val recorded           = meta("pdc_x").properties(SparkExpressionPrepass.RestoredInitialLoadProperty)
    recorded should include(current)
    val older   = recorded.replace(current, s"$earlier AS openivm_legacy, $earlier")
    val visible = spark.table("pdc_x").schema
    spark
      .sql(older)
      .write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
      .save(meta("pdc_x").location)
    sql(s"ALTER TABLE delta.`${meta("pdc_x").location}` ADD CONSTRAINT legacy CHECK (openivm_legacy IS NOT NULL)")
    val restated = meta("pdc_x").copy(
      lastVersion = backingVersion("pdc_x"),
      properties = meta("pdc_x").properties + (SparkExpressionPrepass.RestoredInitialLoadProperty -> older)
    )
    MvCatalog.upsert(spark, restated)
    RefreshPolicyTransition.publishView(spark, ident("pdc_x"), restated, visible)
    val drift = RecordedProjection.rederived(spark, ident("pdc_x"), meta("pdc_x"))
    drift should not be empty
    RecordedProjection.rebuildsInPlace(spark, meta("pdc_x"), drift.get) shouldBe false

    sql("INSERT INTO pdc_x_src VALUES (4, 'c', 3.25)")
    val before  = (backingVersion("pdc_x"), meta("pdc_x").lastVersion, meta("pdc_x").refreshPolicy)
    val refused = intercept[AnalysisException](cine("pdc_x", query)).getMessage
    refused should include(RecordedProjection.ErrorClass)
    refused should include(
      "DROP MATERIALIZED VIEW `pdc_x` CASCADE, which also drops the views and streaming tables that read it"
    )
    refused should include("the next CREATE MATERIALIZED VIEW IF NOT EXISTS creates it")
    (backingVersion("pdc_x"), meta("pdc_x").lastVersion, meta("pdc_x").refreshPolicy) shouldBe before
  }

  it("leaves a changed definition, and a drifted AUTO view, to the paths they took") {
    sql("CREATE TABLE pdc_c_runs (a STRING, b STRING, seq INT, v INT) USING DELTA")
    sql("INSERT INTO pdc_c_runs VALUES ('x','p',1,10),('x','p',2,11),('x','p',4,12),('y','p',3,14)")
    val query =
      s"SELECT a, b, grp, COUNT(*) AS n, MIN(seq) AS `first-seq` FROM (SELECT a, b, seq, $streak AS grp " +
        "FROM pdc_c_runs) GROUP BY a, b, grp"
    cine("pdc_c_strict", query)
    cine("pdc_c_auto", query, policy = "AUTO")
    cine("pdc_c_inc", query, policy = "INCREMENTAL")
    Seq("pdc_c_strict", "pdc_c_auto", "pdc_c_inc").foreach(view => storedByEarlierBuild(view, Map("grp" -> LongType)))
    sql("INSERT INTO pdc_c_runs VALUES ('y','p',4,16)")

    // Another definition, which records another query hash, is not a restatement: the view keeps its table.
    val changed = query.replace("COUNT(*) AS n", "COUNT(v) AS n")
    val kept    = backingVersion("pdc_c_strict")
    cine("pdc_c_strict", changed, digest = "fedcba9876543210fedcba9876543210")
    backingVersion("pdc_c_strict") shouldBe kept
    sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS pdc_c_strict REFRESH POLICY $strict AS $changed")
    backingVersion("pdc_c_strict") shouldBe kept
    intercept[AnalysisException](refresh("pdc_c_strict")).getMessage should include(RecordedProjection.ErrorClass)
    backingVersion("pdc_c_strict") shouldBe kept

    // AUTO and INCREMENTAL rebuild the view on its refresh, as before, and its restatement leaves it to that refresh.
    Seq("pdc_c_auto" -> "AUTO", "pdc_c_inc" -> "INCREMENTAL").foreach { case (view, policy) =>
      withClue(s"$view: ") {
        val before = backingVersion(view)
        cine(view, query, policy = policy)
        backingVersion(view) shouldBe before
        refresh(view) shouldBe ("full_refresh_executed" -> RecordedProjection.Reason)
        typedAsDefined(view, query)
        assertMvCorrect(view, query)
      }
    }

    // The drift is the view's own, so ELIGIBILITY names it ahead of a session that syncs its state asynchronously.
    spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "true")
    try {
      def eligibility(view: String) = {
        val row = sql(s"SHOW OPENIVM REFRESH ELIGIBILITY $view EXPECT QUERY HASH '$hash'").head()
        row.getString(0) -> row.getString(4)
      }
      eligibility("pdc_c_strict") shouldBe ("lifecycle_required" -> RecordedProjection.Reason)
      eligibility("pdc_c_auto") shouldBe ("lifecycle_required"   -> "async_unsupported")
    } finally spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "false")
  }
}
