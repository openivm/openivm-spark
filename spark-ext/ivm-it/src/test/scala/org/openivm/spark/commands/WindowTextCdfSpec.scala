package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaTableVersion, FeatureGate, MvCatalog, RetainedDeltaRows}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class WindowTextCdfSpec extends IvmParitySpecBase("window-text-cdf") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"                -> "UTC",
    "spark.hadoop.fs.file.impl"                 -> classOf[InventoryLookupFileSystem].getName,
    "spark.hadoop.fs.file.impl.disable.cache"   -> "true",
    FeatureGate.StateSyncAsyncEnabledKey        -> "false",
    FeatureGate.StrictRepairEnabledKey          -> "false",
    FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true"
  )

  private val bad              = "CAST(X'80FF' AS STRING)"
  private val valid            = "CAST(X'EFBFBDEFBFBD' AS STRING)"
  private val owner            = "CAST(X'C0' AS STRING)"
  private val hash             = "0123456789abcdef0123456789abcdef"
  private val strict           = "REFRESH POLICY INCREMENTAL STRICT"
  private def meta(mv: String) = MvCatalog.lookup(spark, TableIdentifier(mv)).get
  private def create(mv: String, body: String, policy: String = strict): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"$policy AS $body"
    ).collect()

  private def refresh(mv: String, outcome: String = "incremental_executed"): Unit =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome") shouldBe outcome

  private def checkClock(mv: String, query: String): Unit = {
    val micros = DateTimeUtils.instantToMicros(ClockedCdf.recordedInstant(meta(mv)).get)
    assertMvCorrect(mv, query.replace("current_timestamp()", s"timestamp_micros($micros)"))
  }

  private def historical(mv: String, key: String, tag: String): Unit = {
    val saved = meta(mv)
    CommandLocalState.withDmlBypass {
      sql(s"UPDATE delta.`${saved.location}` SET tag='$tag' WHERE hex($key)='80FF'").collect()
    }
    val written = mvDataVersion(mv)
    written should be > saved.lastVersion
    MvCatalog.upsert(spark, saved.copy(lastVersion = written))
  }

  private def refuseStaleClock(mv: String, grouped: Boolean): Unit = {
    def progress = (
      mvDataVersion(mv),
      meta(mv),
      CdfWatermarkCatalog.getAll(spark, mv, meta(mv).sourceTables),
      RetainedDeltaRows.pending(spark, mv)
    )
    val prior = progress
    if (grouped) intercept[AnalysisException](refreshMv(mv)).getMessage should include("historical CDF text cut")
    else intercept[IllegalArgumentException](refreshMv(mv)).getMessage should include("recorded clocked baseline")
    progress shouldBe prior
  }

  for ((label, policy) <- Seq("auto" -> "", "strict" -> strict)) {
    it(s"keeps $label text partitions distinct through a late append and a byte-only key move") {
      val src  = s"wtx_${label}_src"
      val mv   = s"wtx_${label}_mv"
      val body = s"SELECT k,id,count(*) OVER (PARTITION BY k) AS c FROM $src"
      sql(s"CREATE TABLE $src(k STRING,id INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES ($bad,1),($bad,2),($valid,3),(NULL,4)")
      create(mv, body, policy)
      sql(s"DELETE FROM $src WHERE id=1")
      val end = DeltaTableVersion.requireLatest(spark, src)
      CommandConcurrencyInjection.withAfterRefreshCollect {
        sql(s"INSERT INTO $src VALUES ($bad,5)").collect()
      }(refresh(mv))
      CdfWatermarkCatalog.get(spark, mv, meta(mv).sourceTables.head) shouldBe Some(end)
      assertMvCorrect(mv, s"$body VERSION AS OF $end")
      refresh(mv)
      assertMvCorrect(mv, body)
      sql(s"UPDATE $src SET k=$valid WHERE id=2")
      refresh(mv)
      assertMvCorrect(mv, body)
      refresh(mv, "no_pending_deltas")
      assertMvCorrect(mv, body)
    }
  }

  private def inputs(driver: String, side: String): Unit = {
    sql(s"CREATE TABLE $driver(resource STRING,n INT,occurred TIMESTAMP,owner STRING) USING DELTA")
    sql(s"""INSERT INTO $driver VALUES ($bad,1,TIMESTAMP '2024-01-01',$owner),
           |($bad,2,TIMESTAMP '2024-01-02',$owner),($valid,3,TIMESTAMP '2024-01-03','x')""".stripMargin)
    sql(s"CREATE TABLE $side(id STRING,tag STRING) USING DELTA")
    sql(s"INSERT INTO $side VALUES ($owner,'A'),(CAST(X'EFBFBD' AS STRING),'B'),('x',$bad)")
  }

  for ((label, agg) <- Seq("ordinary" -> "min", "log" -> "min", "cdf" -> "max")) {
    it(s"repairs the clocked driver from raw CDF keys with lookup $agg ($label)") {
      val driver = s"wtx_${label}_events"
      val side   = s"wtx_${label}_tags"
      val mv     = s"wtx_${label}_days"
      val lookup = if (label == "ordinary") side else s"$side WITH ('changeFeedMode'='$label')"
      inputs(driver, side)
      val body = s"""WITH cutoff AS (SELECT current_timestamp() ts),
         |events AS (SELECT e.* FROM $driver e CROSS JOIN cutoff WHERE e.occurred <= cutoff.ts),
         |states AS (SELECT *,lead(n) OVER (PARTITION BY resource ORDER BY n, struct(*)) AS following FROM events)
         |SELECT coalesce(resource,'-') k,n,following,o.tag FROM states s
         |LEFT JOIN (SELECT id,$agg(tag) tag FROM $side GROUP BY id) o ON s.owner=o.id""".stripMargin
      create(mv, body.replace(side, lookup))
      sql(s"DELETE FROM $driver WHERE n=1")
      refresh(mv)
      checkClock(mv, body)
      sql(s"INSERT INTO $driver VALUES ($bad,4,TIMESTAMP '2024-01-04',$owner)")
      refresh(mv)
      checkClock(mv, body)
      if (label == "ordinary") {
        historical(mv, "k", "stale")
        refuseStaleClock(mv, grouped = true)
      }
    }
  }

  private def ranked(driver: String, side: String): String =
    s"""WITH events AS (SELECT *,row_number() OVER (PARTITION BY resource ORDER BY n, struct(*)) AS pos FROM $driver),
       |names AS (SELECT *,row_number() OVER (PARTITION BY id ORDER BY tag) AS rn FROM $side)
       |SELECT d.resource,d.pos,o.tag,current_timestamp() AS checked FROM events d
       |LEFT JOIN (SELECT id,tag FROM names WHERE rn=1) o ON d.owner=o.id""".stripMargin

  it("retracts the right partition when the lookup ranks by an unrelated expression") {
    val driver = "wtx_expr_events"
    val side   = "wtx_expr_tags"
    val mv     = "wtx_expr_mv"
    inputs(driver, side)
    val body = ranked(driver, side).replace("PARTITION BY id ORDER BY tag", "PARTITION BY length(tag) ORDER BY id, tag")
    create(mv, body.replace(side, s"$side WITH ('changeFeedMode'='cdf')"))
    sql(s"DELETE FROM $driver WHERE n=1")
    refresh(mv)
    checkClock(mv, body)
  }

  it("recovers the exact ranked lookup, driver cut and clock without rewriting a committed refresh") {
    val driver = "wtx_rank_events"
    val side   = "wtx_rank_tags"
    val mv     = "wtx_rank_mv"
    inputs(driver, side)
    create(mv, ranked(driver, s"$side WITH ('changeFeedMode'='cdf')"), "")
    sql(s"UPDATE $side SET tag=CAST(X'80' AS STRING) WHERE id=$owner")
    refresh(mv)
    checkClock(mv, ranked(driver, side))
    val before = meta(mv)
    sql(s"DELETE FROM $driver WHERE n=1")
    val end = DeltaTableVersion.requireLatest(spark, driver)
    intercept[IllegalStateException] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("after window commit")) {
        refreshMv(mv)
      }
    }.getMessage should include("after window commit")
    meta(mv) shouldBe before
    RetainedDeltaRows.pending(spark, mv) should not be empty
    val written = mvDataVersion(mv)
    written should be > before.lastVersion
    sql(s"INSERT INTO $driver VALUES ($bad,4,TIMESTAMP '2024-01-04',$owner)")
    refresh(mv)
    mvDataVersion(mv) shouldBe written
    RetainedDeltaRows.pending(spark, mv) shouldBe None
    checkClock(mv, ranked(s"$driver VERSION AS OF $end", side))
    refresh(mv)
    checkClock(mv, ranked(driver, side))
    refresh(mv)
    checkClock(mv, ranked(driver, side))
  }

  it("proves a cold window against retained lookup rows and refuses a stale owner before progress") {
    val driver = "wtx_prior_events"
    val side   = "wtx_prior_tags"
    val mv     = "wtx_prior_mv"
    inputs(driver, side)
    val seed    = DeltaTableVersion.requireLatest(spark, side)
    val retired = spark.table(side).inputFiles.head
    create(mv, ranked(driver, s"$side WITH ('changeFeedMode'='log','skipChangeCommits'='true')"))
    sql(s"DELETE FROM $side")
    sql(s"DELETE FROM $driver WHERE n=1")
    refresh(mv)
    val body = ranked(driver, s"$side VERSION AS OF $seed")
    checkClock(mv, body)
    historical(mv, "resource", "A")
    val conf = spark.sparkContext.hadoopConfiguration
    conf.set("inventory.retired.file", new Path(retired).getName)
    try refresh(mv)
    finally conf.unset("inventory.retired.file")
    checkClock(mv, body)
    historical(mv, "resource", "stale")
    sql(s"INSERT INTO $side VALUES ('new','new')")
    refuseStaleClock(mv, grouped = false)
  }
}
