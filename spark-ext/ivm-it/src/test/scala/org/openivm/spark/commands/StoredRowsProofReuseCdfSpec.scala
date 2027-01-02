package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog, PublicOutputNames, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.concurrent.atomic.AtomicLong

/** The refresh that publishes the rows of a view a STRING input feeds records that they are its definition's rows at
  * the input versions it consumed, so the first refresh of a new driver, as each scheduled dbt run starts, reads only
  * its changes instead of the view and its definition's rows (#481). Any write to the view's table other than
  * maintenance, another build, another definition, or a record the driver lost leaves the refresh to prove the rows,
  * and rows that are not Spark's are refused or recomputed as before (#363).
  */
class StoredRowsProofReuseCdfSpec extends IvmParitySpecBase("stored-rows-proof-reuse") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey          -> "true",
    FeatureGate.StateSyncAsyncEnabledKey   -> "false",
    FeatureGate.StatePathKey               -> s"$warehouseDir/state",
    "spark.databricks.delta.stats.collect" -> "true"
  )

  private val hash = "0123456789abcdef0123456789abcdef"
  private val rows = 20000

  private def ident(view: String)          = spark.sessionState.sqlParser.parseTableIdentifier(view)
  private def meta(view: String)           = MvCatalog.lookup(spark, ident(view)).get
  private def backingVersion(view: String) = DeltaLog.forTable(spark, new Path(meta(view).location)).update().version

  private def projection(src: String) = s"SELECT id AS dim_key, name, g, x FROM $src"
  private def aggregate(src: String)  = s"SELECT g, COUNT(*) AS n, SUM(x) AS s FROM $src GROUP BY g"

  private def seed(src: String, count: Int): Unit = {
    sql(s"CREATE TABLE $src (id BIGINT, name STRING, g STRING, x DECIMAL(38,10)) USING DELTA")
    sql(
      s"INSERT INTO $src SELECT id, CONCAT('n', CAST(id AS STRING)), CONCAT('g', CAST(id % 7 AS STRING)), " +
        s"CAST(id % 97 AS DECIMAL(38,10)) / 7 FROM range(1, ${count + 1})"
    )
  }

  private var added = 0L
  private def change(src: String): Unit = {
    added += 1
    sql(s"INSERT INTO $src VALUES (${1000000L + added}, 'late$added', 'g${added % 3}', 0.0000004444)")
  }

  private def create(view: String, policy: String, query: String, orReplace: Boolean = false): Unit = {
    val key = if (query.contains("dim_key")) """, 'openivm.contract.uniqueKey'='["dim_key"]'""" else ""
    sql(
      s"CREATE ${if (orReplace) "OR REPLACE " else ""}MATERIALIZED VIEW $view TBLPROPERTIES " +
        s"('${MaterializedViewLifecycle.QueryHashKey}'='$hash'$key) REFRESH POLICY $policy AS $query"
    )
  }

  /** The outcome and reason of a refresh of `view`, and the outcome its stored-rows proof reports. */
  private def refresh(view: String): (String, String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    val id  = row.getAs[String]("refresh_id")
    val proof = RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == id)
      .find(_.stepName == "stored_rows_proof")
      .fold("none") { step =>
        val at = step.detail.indexOf("outcome=")
        if (at < 0) "failed" else step.detail.substring(at)
      }
    (row.getAs[String]("outcome"), row.getAs[String]("reason"), proof)
  }

  /** Refreshes `view` incrementally, proving the rows of the version of its table it starts from. */
  private def proved(view: String): Unit = {
    val start               = backingVersion(view)
    val (outcome, _, proof) = refresh(view)
    (outcome, proof) shouldBe ("incremental_executed" -> s"outcome=proved;version=$start")
  }

  /** The rows the tasks of `body` read from files. */
  private def rowsRead(body: => Unit): Long = {
    val sc   = spark.sparkContext
    val read = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
        Option(event.taskMetrics).foreach(metrics => read.addAndGet(metrics.inputMetrics.recordsRead))
    }
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      body
      OpenIvmCostCountBus.drain(sc)
      read.get()
    } finally sc.removeSparkListener(listener)
  }

  /** A new driver has made no proof of its own. */
  private def newDriver(): Unit = ExactTextCdf.forgetProofsForTesting()

  /** Records the backing table's latest commit as the view's own, as a refresh would. */
  private def acknowledge(view: String): Unit =
    MvCatalog.upsert(spark, meta(view).copy(lastVersion = backingVersion(view)))

  private def recorded(view: String): Option[String] = meta(view).properties.get(ExactTextCdf.ProvenProperty)

  private def record(view: String, value: Option[String]): Unit = {
    val current = meta(view)
    val kept    = current.properties - ExactTextCdf.ProvenProperty
    MvCatalog.upsert(spark, current.copy(properties = kept ++ value.map(ExactTextCdf.ProvenProperty -> _)))
  }

  /** Rounds each stored sum to 6 places, as an earlier build's refreshes did (#345), in a commit the view records. */
  private def rounded(view: String, src: String): Unit = {
    CommandLocalState.withDmlBypass {
      sql(s"UPDATE delta.`${meta(view).location}` SET s = CAST(ROUND(s, 6) AS DECIMAL(38,10))").collect()
    }
    acknowledge(view)
    spark.table(view).select("g", "n", "s").exceptAll(spark.sql(aggregate(src))).count() should be > 0L
  }

  private def withBuild[A](build: String)(body: => A): A = {
    spark.conf.set(MaintenanceBuild.TestBuildKey, build)
    try body
    finally spark.conf.unset(MaintenanceBuild.TestBuildKey)
  }

  it("reads only its changes on a new driver's first refresh, as on the refreshes after it") {
    val src         = "pru_src"
    val (proj, agg) = ("pru_proj", "pru_agg")
    seed(src, rows)
    create(proj, "INCREMENTAL STRICT", projection(src))
    create(agg, "INCREMENTAL STRICT", aggregate(src))
    change(src)
    Seq(proj, agg).foreach { view =>
      val (outcome, _, proof) = refresh(view)
      (outcome, proof) shouldBe ("incremental_executed" -> "outcome=skipped;reason=create_cut")
    }
    def measured(from: String): Seq[Long] = Seq(proj, agg).map { view =>
      var proof = ""
      val read  = rowsRead { proof = refresh(view)._3 }
      withClue(s"$view: ")(proof should startWith(s"outcome=reused;from=$from"))
      read
    }
    newDriver()
    change(src)
    val cold = measured("recorded")
    change(src)
    val warm = measured("session")
    Seq(proj, agg).zip(cold.zip(warm)).foreach { case (view, (first, later)) =>
      withClue(s"$view read $first rows on a new driver's first refresh and $later on the next: ") {
        first should be < rows / 4L
        first should be <= later + rows / 20L
      }
    }
    assertMvCorrect(proj, projection(src))
    assertMvCorrect(agg, aggregate(src))
  }

  it("keeps the recorded proof across OPTIMIZE and VACUUM of the view's table and its source") {
    val src  = "prm_src"
    val view = "prm_proj"
    seed(src, rows)
    create(view, "INCREMENTAL STRICT", projection(src))
    change(src)
    refresh(view)._1 shouldBe "incremental_executed"
    val proven = backingVersion(view)
    Seq(s"delta.`${meta(view).location}`", src).foreach { table =>
      sql(s"OPTIMIZE $table").collect()
      sql(s"VACUUM $table RETAIN 168 HOURS").collect()
    }
    backingVersion(view) should be > proven
    newDriver()
    change(src)
    var proof = ""
    val cold  = rowsRead { proof = refresh(view)._3 }
    proof shouldBe s"outcome=reused;from=recorded;version=$proven"
    change(src)
    val warm = rowsRead { refresh(view)._3 should startWith("outcome=reused;from=session") }
    withClue(s"$cold rows after maintenance on a new driver, $warm on the next refresh: ") {
      cold should be <= warm + rows / 20L
    }
    assertMvCorrect(view, projection(src))
  }

  it("reuses and reconstructs a proof after refreshing NULL or empty text partitions") {
    val src   = "prp_src"
    val view  = "prp_proj"
    val query = projection(src)
    seed(src, 50)
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES " +
        s"('${MaterializedViewLifecycle.QueryHashKey}'='$hash', " +
        """'openivm.contract.uniqueKey'='["dim_key"]') """ +
        s"PARTITIONED BY (g) REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    recorded(view) shouldBe None
    Seq("NULL", "''").zipWithIndex.foreach { case (region, i) =>
      val before = backingVersion(view)
      sql(s"INSERT INTO $src VALUES (${1000000 + i}, 'partition $i', $region, 1.0000000000)")
      val (outcome, _, proof) = refresh(view)
      outcome shouldBe "incremental_executed"
      if (i > 0) proof shouldBe s"outcome=reused;from=recorded;version=$before"
      recorded(view) should not be empty
      newDriver()
    }
    record(view, None)
    change(src)
    proved(view)
    val expected = NetProjection.storedPartitions(spark.sql(query), Set("g"))
    val actual   = spark.table(view).selectExpr(expected.columns.toSeq: _*)
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
    newDriver()
    change(src)
    refresh(view)._3 should startWith("outcome=reused;from=recorded")
  }

  it("reconstructs partition proofs using renamed public columns") {
    Seq(false, true).foreach { distinct =>
      val src  = if (distinct) "prmap_dist_src" else "prmap_proj_src"
      val view = if (distinct) "prmap_dist_mv" else "prmap_proj_mv"
      seed(src, 20)
      val query =
        if (distinct) s"SELECT DISTINCT g AS _region FROM $src"
        else s"SELECT id AS dim_key, name, g AS _region, x FROM $src"
      val key = if (distinct) "" else """, 'openivm.contract.uniqueKey'='["dim_key"]'"""
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES " +
          s"('${MaterializedViewLifecycle.QueryHashKey}'='$hash'$key) " +
          s"PARTITIONED BY (_region) REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
      val physical = PublicOutputNames.of(meta(view).properties).physical("_region")
      physical should not be "_region"
      spark.sql(meta(view).querySql).columns should contain(physical)
      DeltaLog.forTable(spark, new Path(meta(view).location)).update().metadata.partitionColumns should contain(
        physical
      )
      sql(s"INSERT INTO $src VALUES (1000000, 'empty partition', '', 1.0000000000)")
      refresh(view)._1 shouldBe "incremental_executed"
      record(view, None)
      newDriver()
      change(src)
      proved(view)
      val expected = NetProjection.storedPartitions(spark.sql(query), Set("_region"))
      val actual   = spark.table(view).selectExpr(expected.columns.toSeq: _*)
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    }
  }

  it("proves the rows again after another writer changed the view's table, and refuses or recomputes as before") {
    val src                  = "prw_src"
    val (strict, auto, same) = ("prw_strict", "prw_auto", "prw_same")
    seed(src, 50)
    Seq(strict -> "INCREMENTAL STRICT", auto -> "AUTO", same -> "INCREMENTAL STRICT").foreach { case (view, policy) =>
      create(view, policy, aggregate(src))
    }
    change(src)
    Seq(strict, auto, same).foreach(refresh(_)._1 shouldBe "incremental_executed")
    Seq(strict, auto).foreach(rounded(_, src))
    // A write that keeps every value is still not a commit of the view's own.
    CommandLocalState.withDmlBypass(sql(s"UPDATE delta.`${meta(same).location}` SET s = s").collect())
    acknowledge(same)
    newDriver()
    change(src)
    val before  = (backingVersion(strict), meta(strict))
    val refused = intercept[AnalysisException](refresh(strict))
    refused.getMessage should include("historical CDF text cut")
    refused.getMessage should include("SET REFRESH POLICY AUTO")
    (backingVersion(strict), meta(strict)) shouldBe before
    refresh(auto) shouldBe (("full_refresh_executed", "cdf_rebaseline", "failed"))
    proved(same)
    Seq(auto, same).foreach(assertMvCorrect(_, aggregate(src)))
  }

  it("proves the rows again when the driver that refreshed last lost its record or left an earlier one") {
    val src  = "prl_src"
    val view = "prl_agg"
    seed(src, 200)
    create(view, "INCREMENTAL STRICT", aggregate(src))
    change(src)
    refresh(view)._1 shouldBe "incremental_executed"
    val earlier = recorded(view)
    earlier should not be empty
    change(src)
    refresh(view)._3 should startWith("outcome=reused;from=session")
    recorded(view) should not be earlier
    // A driver that stopped after publishing the refresh but before recording it leaves the record before.
    record(view, earlier)
    newDriver()
    change(src)
    proved(view)
    assertMvCorrect(view, aggregate(src))
    record(view, None)
    newDriver()
    change(src)
    proved(view)
    newDriver()
    change(src)
    refresh(view)._3 should startWith("outcome=reused;from=recorded")
    assertMvCorrect(view, aggregate(src))
  }

  it("proves the rows again under another build, which then reuses its own record") {
    val src  = "prb_src"
    val view = "prb_proj"
    seed(src, 200)
    create(view, "INCREMENTAL STRICT", projection(src))
    change(src)
    refresh(view)._1 shouldBe "incremental_executed"
    withBuild("replaced") {
      newDriver()
      change(src)
      proved(view)
      newDriver()
      change(src)
      refresh(view)._3 should startWith("outcome=reused;from=recorded")
    }
    newDriver()
    change(src)
    proved(view)
    assertMvCorrect(view, projection(src))
  }

  it("refuses or recomputes rows an earlier build recorded as its own but this build derives differently (#363)") {
    val src            = "pre_src"
    val (strict, auto) = ("pre_strict", "pre_auto")
    seed(src, 50)
    Seq(strict -> "INCREMENTAL STRICT", auto -> "AUTO").foreach { case (view, policy) =>
      create(view, policy, aggregate(src))
    }
    withBuild("earlier") {
      change(src)
      Seq(strict, auto).foreach(refresh(_)._1 shouldBe "incremental_executed")
      // The earlier build rounded its sums and recorded the rounded rows as its definition's.
      Seq(strict, auto).foreach { view =>
        val proven = backingVersion(view)
        val kept   = recorded(view).get
        rounded(view, src)
        record(view, Some(kept.replace(s"@$proven:", s"@${backingVersion(view)}:")))
      }
    }
    newDriver()
    change(src)
    val before  = (backingVersion(strict), meta(strict))
    val refused = intercept[AnalysisException](refresh(strict))
    refused.getMessage should include("historical CDF text cut")
    (backingVersion(strict), meta(strict)) shouldBe before
    refresh(auto) shouldBe (("full_refresh_executed", "cdf_rebaseline", "failed"))
    assertMvCorrect(auto, aggregate(src))
  }

  it("needs no proof under another build for a view that reads no text, whatever literals it names") {
    sql("CREATE TABLE pnt_src (id INT, d DATE, ts TIMESTAMP, x INT) USING DELTA")
    sql("INSERT INTO pnt_src VALUES (1, DATE'2024-02-01', TIMESTAMP'2024-02-01 10:00:00', 5)")
    val month = "date_trunc('month', ts)"
    val views = Seq(
      "pnt_proj" -> "SELECT id, x, 'eur' AS unit, CAST(d AS STRING) AS day FROM pnt_src WHERE d >= '2024-01-01'",
      "pnt_agg"  -> s"SELECT $month AS g, COUNT(*) AS n, SUM(x) AS s FROM pnt_src GROUP BY $month"
    )
    views.foreach { case (view, query) => create(view, "INCREMENTAL STRICT", query) }
    sql("INSERT INTO pnt_src VALUES (2, DATE'2024-03-01', TIMESTAMP'2024-02-02 10:00:00', 6)")
    newDriver()
    withBuild("next") {
      views.foreach { case (view, query) =>
        val (outcome, _, proof) = refresh(view)
        (view, outcome, proof) shouldBe ((view, "incremental_executed", "none"))
        assertMvCorrect(view, query)
      }
    }
  }

  it("never reuses the proof of a definition that changed") {
    val src     = "prd_src"
    val view    = "prd_proj"
    val changed = s"${projection(src)} WHERE x >= 0"
    seed(src, 200)
    create(view, "INCREMENTAL STRICT", projection(src))
    change(src)
    refresh(view)._1 shouldBe "incremental_executed"
    // The same rows under another definition text.
    MvCatalog.upsert(spark, meta(view).copy(querySql = s"${meta(view).querySql} "))
    newDriver()
    change(src)
    proved(view)
    // dbt's on_query_change rebuilds the view under the changed definition.
    create(view, "INCREMENTAL STRICT", changed, orReplace = true)
    newDriver()
    change(src)
    refresh(view)._3 should not startWith "outcome=reused"
    newDriver()
    change(src)
    refresh(view)._3 should startWith("outcome=reused;from=recorded")
    assertMvCorrect(view, changed)
  }
}
