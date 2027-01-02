package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.delta.DeltaOperations
import org.apache.spark.sql.delta.actions.AddFile
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaTableVersion, FeatureGate, MvCatalog, RetainedDeltaRows}
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBRegistry, RocksDBCodec}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.FileNotFoundException

class DeltaPriorReadSpec extends IvmParitySpecBase("delta-prior-read") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"              -> "UTC",
    FeatureGate.StrictRepairEnabledKey        -> "false",
    FeatureGate.ProfileRefreshKey             -> "true",
    "spark.hadoop.fs.file.impl"               -> classOf[InventoryLookupFileSystem].getName,
    "spark.hadoop.fs.file.impl.disable.cache" -> "true"
  )

  private def log(table: String) = DeltaTableVersion.deltaLogOption(spark, table).get
  private def meta(view: String) = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
  private def create(view: String, query: String, source: String, mode: String, reason: String): Unit = {
    val policy = query.replace(source, s"$source WITH ('changeFeedMode'='$mode','skipChangeCommits'='false')")
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $policy")
    val saved = meta(view)
    DeltaInputs
      .program(spark, saved.querySql, sql(saved.querySql).queryExecution.analyzed, saved.sourceTables)
      .plan
      .reason shouldBe reason
    check(view)
  }

  private def check(view: String): Unit = {
    val saved    = meta(view)
    val micros   = DateTimeUtils.instantToMicros(ClockedCdf.recordedInstant(saved).get)
    val expected = saved.querySql.replace("current_timestamp()", s"timestamp_micros($micros)")
    val cursors  = CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(saved.name), saved.sourceTables)
    saved.sourceTables.foreach(t => cursors(t) shouldBe log(t).update().version)
    spark.table(view).schema.map(f => f.name -> f.dataType) shouldBe sql(expected).schema.map(f => f.name -> f.dataType)
    assertMvCorrect(view, expected)
  }

  private def without(path: String)(body: => Unit): Unit = {
    val conf = spark.sparkContext.hadoopConfiguration
    conf.set("inventory.retired.file", new Path(path).getName)
    try body
    finally conf.unset("inventory.retired.file")
  }

  private def requiresFile(mv: String, path: String): Unit = {
    val name = MvCommandHelper.metaName(meta(mv).name)
    def progress = {
      val m       = meta(mv)
      val pending = RetainedDeltaRows.pending(spark, name)
      val db      = OpenIvmRocksDBRegistry.getOrOpen(spark, RetainedDeltaRows.statePath(spark, name), Seq.empty)
      val segments = db.withSession {
        db.prefixScan("default", RocksDBCodec.utf8("accepted_input:")).map(t => RocksDBCodec.fromUtf8(t._1)).toSet
      }
      (
        mvDataVersion(mv),
        m.lastVersion,
        m.properties,
        CdfWatermarkCatalog.getAll(spark, name, m.sourceTables),
        segments,
        pending
      )
    }
    val before = progress
    without(path) {
      intercept[FileNotFoundException](refreshMv(mv)).getMessage should include(new Path(path).getName)
    }
    progress shouldBe before
  }

  private def compact(table: String, predicate: String = ""): String = {
    def files = spark.table(table).inputFiles.toSet
    val old   = files
    sql(s"OPTIMIZE $table $predicate").collect()
    val retired = old -- files
    retired should not be empty
    retired.head
  }

  private def drivers(name: String, empty: Boolean = false): Unit = {
    sql(s"CREATE TABLE $name(resource STRING,n INT,occurred TIMESTAMP,owner STRING) USING DELTA")
    if (!empty) sql(s"INSERT INTO $name VALUES ('r',1,TIMESTAMP '2024-01-01','x'),('r',2,TIMESTAMP '2024-01-02','x')")
  }

  private def first(driver: String, lookup: String): String = s"""WITH cutoff AS (SELECT current_timestamp() ts),
    |events AS (SELECT e.* FROM $driver e CROSS JOIN cutoff WHERE e.occurred <= cutoff.ts),
    |states AS (SELECT *,lead(n) OVER (PARTITION BY resource ORDER BY n, struct(*)) AS following FROM events)
    |SELECT coalesce(resource,'-') k, n, following, o.tag FROM states s
    |LEFT JOIN (SELECT id,max(tag) tag FROM $lookup GROUP BY id) o ON s.owner=o.id""".stripMargin

  private def ranked(driver: String, lookup: String, extra: String = ""): String = {
    val code = if (extra.isEmpty) "" else ",c.code"
    s"""WITH ranked AS (SELECT *,row_number() OVER (PARTITION BY resource ORDER BY n, struct(*)) AS pos FROM $driver),
       |names AS (SELECT *,row_number() OVER (PARTITION BY length(tag) ORDER BY id, struct(*)) AS rn FROM $lookup)
       |SELECT d.resource,d.pos,o.tag$code,current_timestamp() AS checked FROM ranked d
       |LEFT JOIN (SELECT id,tag FROM names WHERE rn=1) o ON d.owner=o.id $extra""".stripMargin
  }

  for ((agg, mode) <- Seq("sum(v)" -> "log", "max_by(v,v)" -> "cdf"))
    it(s"traces aligned $agg owners from $mode images without a retired payload") {
      val src = s"prg_$mode"
      val mv  = s"${src}_mv"
      sql(s"CREATE TABLE $src(k INT,v INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,1),(1,2)")
      sql(s"INSERT INTO $src VALUES (2,3)")
      val query = s"""WITH src AS (SELECT * FROM $src),
        |a AS (SELECT k,$agg total FROM src GROUP BY k), b AS (SELECT k,count(*) n FROM src GROUP BY k)
        |SELECT a.k,a.total,b.n FROM a LEFT JOIN b ON a.k=b.k""".stripMargin
      create(mv, query, src, mode, "group_recompute_keys")
      val old = compact(src)
      without(old) {
        if (mode == "cdf") {
          refreshMv(mv)
          check(mv)
        }
        sql(s"INSERT INTO $src VALUES (3,4),(3,5)")
        refreshMv(mv)
        check(mv)
      }
    }

  it("bypasses the old inventory lookup for a proven empty driver and target") {
    drivers("pre_driver", empty = true)
    sql("CREATE TABLE pre_side(id STRING,tag STRING) USING DELTA")
    sql("INSERT INTO pre_side VALUES ('x','A')")
    sql("INSERT INTO pre_side VALUES ('x','B')")
    create("pre_mv", first("pre_driver", "pre_side"), "pre_side", "cdf", "clocked_window_partition")
    val old = compact("pre_side")
    without(old)(refreshMv("pre_mv"))
    check("pre_mv")
  }

  it("checks a required external deletion vector before staging a retained driver append") {
    val conf = Map(
      "spark.databricks.delta.stats.collect"                     -> "true",
      "spark.databricks.delta.delete.deletionVectors.persistent" -> "true"
    )
    MvCommandHelper.withSessionConf(spark, conf) {
      drivers("prv_driver")
      sql(
        "CREATE TABLE prv_side(id STRING,tag STRING,pos BIGINT) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors'='true')"
      )
      sql("INSERT INTO prv_side SELECT 'x','one',id FROM range(128)")
      sql("INSERT INTO prv_side VALUES ('y','two',999)")
      sql("DELETE FROM prv_side WHERE pos=5")
      val table  = log("prv_side")
      val file   = table.update().allFiles.collect().find(_.deletionVector != null).get
      val vector = file.deletionVector.absolutePath(table.dataPath).toString
      val driver = "prv_driver WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
      create("prv_mv", first(driver, "prv_side"), "prv_side", "cdf", "clocked_window_partition")
      compact("prv_side")
      table.update().allFiles.collect().map(_.path) should not contain file.path
      sql("DELETE FROM prv_side WHERE pos=6")
      val live = table.update().allFiles.collect().find(_.deletionVector != null).get
      sql("INSERT INTO prv_driver VALUES ('r',3,TIMESTAMP '2024-01-03','y')")
      requiresFile("prv_mv", live.deletionVector.absolutePath(table.dataPath).toString)
      without(vector)(refreshMv("prv_mv"))
      check("prv_mv")
    }
  }

  for (mode <- Seq("log", "cdf"))
    it(s"prunes the retired EU partition of the $mode lookup before a US correction") {
      val driver = s"prp_driver_$mode"
      val src    = s"prp_side_$mode"
      val mv     = s"prp_result_$mode"
      drivers(driver)
      sql(s"CREATE TABLE $src(id STRING,tag STRING,region STRING) USING DELTA PARTITIONED BY (region)")
      sql(s"INSERT INTO $src VALUES ('x','A','US'),('x','other','EU')")
      sql(s"INSERT INTO $src VALUES ('y','other','EU')")
      val side = s"$src WHERE region='US'"
      if (mode == "log") create(mv, first(driver, side), src, mode, "clocked_window_partition")
      else create(mv, ranked(driver, side), src, mode, "clocked_lookup_windows")
      val old = compact(src, "WHERE region='EU'")
      sql(s"UPDATE $src SET tag='B' WHERE region='US'")
      without(old)(refreshMv(mv))
      check(mv)
    }

  private def grid(red: String, blue: String, bounds: String): String = s"""WITH entries AS (
    | SELECT 'red' k,d,v,tag FROM $red UNION ALL SELECT 'blue' k,d,v,tag FROM $blue
    |), tags AS (SELECT 'red' k UNION ALL SELECT 'blue' k),
    |bounds AS ($bounds), days AS (SELECT explode(sequence(first_day,7)) AS d FROM bounds),
    |totals AS (SELECT k,d,sum(v) amount FROM entries GROUP BY k,d)
    |SELECT t.k,c.d,sum(coalesce(a.amount,0)) OVER (
    |PARTITION BY t.k ORDER BY c.d, a.amount ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS n,
    |current_timestamp() AS refreshed FROM tags t CROSS JOIN days c
    |LEFT JOIN totals a ON t.k=a.k AND c.d=a.d""".stripMargin

  it("skips old calendar bounds when every literal key is already covered") {
    sql("CREATE TABLE prb_red(d INT,v INT,tag STRING) USING DELTA")
    sql("CREATE TABLE prb_blue(d INT,v INT,tag STRING) USING DELTA")
    sql("INSERT INTO prb_red VALUES (4,1,'a')")
    sql("INSERT INTO prb_red VALUES (4,1,'b')")
    sql("INSERT INTO prb_blue VALUES (5,1,'z')")
    val q = grid("prb_red", "prb_blue", "SELECT cast(sum(v) AS INT) AS first_day FROM entries")
    create("prb_mv", q, "prb_red", "log", "calendar_grid_repair")
    val old = compact("prb_red")
    sql("INSERT INTO prb_red VALUES (6,1,'a')")
    sql("INSERT INTO prb_blue VALUES (6,1,'z')")
    without(old)(refreshMv("prb_mv"))
    check("prb_mv")
  }

  it("uses complete grid coverage even when one side has no new version") {
    sql("CREATE TABLE prg_both(d INT,v INT,tag STRING) USING DELTA")
    sql("CREATE TABLE prg_blue(d INT,v INT,tag STRING) USING DELTA")
    sql("INSERT INTO prg_both VALUES (4,1,'red')")
    sql("INSERT INTO prg_both VALUES (4,1,'blue')")
    sql("INSERT INTO prg_blue VALUES (5,1,'blue')")
    val q = grid("prg_both", "prg_blue", "SELECT cast(sum(v) AS INT) AS first_day FROM entries")
      .replace("'red' k,d,v,tag", "tag k,d,v,tag")
    create("prg_mv", q, "prg_both", "log", "calendar_grid_repair")
    val old = compact("prg_both")
    sql("INSERT INTO prg_both VALUES (6,1,'red'),(6,1,'blue')")
    without(old)(refreshMv("prg_mv"))
    check("prg_mv")
  }

  private def dates(table: String, code: String = "", lookup: String = ""): String =
    s"""SELECT t.day AS ref,to_date(cast(t.day AS STRING),'yyyyMMdd') d,
       |CASE WHEN t.day=t.last THEN year(current_timestamp()) ELSE 2000 END AS yr $code
       |FROM (SELECT day,max(day) OVER () AS last FROM $table) t $lookup""".stripMargin

  private def periodQuery(calendar: String, facts: String): String =
    s"""WITH bounds AS (${dates(calendar)}), raw AS (SELECT * FROM $facts), scored AS (
      | SELECT subject,ref,metric,row_number() OVER(PARTITION BY subject,ref ORDER BY metric DESC) rn
      | FROM raw CROSS JOIN bounds
      |), candidates AS (SELECT DISTINCT subject,metric FROM scored WHERE rn=1),
      |support AS (SELECT subject,count(*) cnt FROM candidates GROUP BY subject)
      |SELECT o.subject,b.d,o.metric,o.rn,b.yr,s.cnt FROM scored o JOIN bounds b ON o.ref=b.ref
      |LEFT JOIN support s ON o.subject <=> s.subject""".stripMargin

  it("rechecks stored periods after a calendar view changes without a source schema change") {
    sql("CREATE TABLE prv_days(day INT) USING DELTA")
    sql("INSERT INTO prv_days VALUES (20240101),(20240102)")
    sql("CREATE VIEW prv_calendar AS SELECT day FROM prv_days")
    sql("CREATE TABLE prv_facts(subject STRING,metric INT) USING DELTA")
    sql("INSERT INTO prv_facts VALUES ('a',1)")
    val mv = "prv_periods"
    val q  = periodQuery("prv_calendar", "prv_facts")
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $q")
    sql("INSERT INTO prv_facts VALUES ('b',2)")
    refreshMv(mv)
    val before = meta(mv)
    val micros = DateTimeUtils.instantToMicros(ClockedCdf.recordedInstant(before).get)
    assertMvCorrect(mv, q.replace("current_timestamp()", s"timestamp_micros($micros)"))
    def cursors = CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(before.name), before.sourceTables)
    val prior   = cursors
    before.properties.contains(ExactTextCdf.ClockedGroupRowsProperty) shouldBe true
    ExactTextCdf.forgetProofsForTesting()
    sql("ALTER VIEW prv_calendar AS SELECT day FROM prv_days WHERE day <> 20240101")
    sql("INSERT INTO prv_facts VALUES ('c',3)")
    val failure = intercept[org.apache.spark.sql.AnalysisException](refreshMv(mv))
    failure.getMessage should include("are not the rows its definition gives")
    mvDataVersion(mv) shouldBe before.lastVersion
    meta(mv).properties shouldBe before.properties
    cursors shouldBe prior
  }

  it("skips collapsed prior candidates when the separate calendar has no changed periods") {
    sql("CREATE TABLE prh_days(day INT) USING DELTA")
    sql("INSERT INTO prh_days VALUES (20240101),(20240102)")
    sql("CREATE TABLE prh_values(subject STRING,metric INT) USING DELTA")
    sql("INSERT INTO prh_values VALUES ('a',1)")
    sql("INSERT INTO prh_values VALUES ('a',2)")
    val q = periodQuery("prh_days", "prh_values")
    create("prh_mv", q, "prh_values", "cdf", "clocked_group_period")
    val old = compact("prh_values")
    sql("INSERT INTO prh_values VALUES ('b',1)")
    without(old)(refreshMv("prh_mv"))
    check("prh_mv")
  }

  private def label = if (spark.version.startsWith("4.")) "tag COLLATE UTF8_LCASE" else "tag"
  private def spelling(src: String) =
    s"(SELECT id,cast(v AS BINARY) code FROM (SELECT DISTINCT id,$label AS v FROM $src)) c"

  private def reordered(mv: String, query: String, src: String, reason: String): Unit = {
    sql(s"CREATE TABLE $src(id STRING,tag STRING,pos INT,d INT,v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES ('x','A',2,4,1),('x','a',1,4,1)")
    create(mv, query, src, "cdf", reason)
    val table = log(src)
    val prev  = table.update().allFiles.collect().toList
    val txn   = table.startTransaction(None, None)
    val next = txn.writeFiles(spark.table(src).coalesce(1).sortWithinPartitions("pos")).collect { case f: AddFile =>
      f.copy(dataChange = false)
    }
    txn.commit(prev.map(_.removeWithTimestamp(dataChange = false)) ++ next, DeltaOperations.Optimize(Nil))
    sql(s"DELETE FROM $src WHERE tag='A'")
    if (spark.version.startsWith("4.")) requiresFile(mv, table.update().allFiles.collect().head.path)
    without(prev.head.path)(refreshMv(mv))
    check(mv)
  }

  describe("DISTINCT spelling after compaction (UTF8_LCASE on Spark 4, binary on Spark 3)") {
    it("keeps the representative in a second clocked lookup") {
      drivers("prd_driver")
      sql("CREATE TABLE prd_names(id STRING,tag STRING) USING DELTA")
      sql("INSERT INTO prd_names VALUES ('x','only')")
      val q = ranked("prd_driver", "prd_names", s"LEFT JOIN ${spelling("prd_extra")} ON d.owner=c.id")
      reordered("prd_mv", q, "prd_extra", "clocked_lookup_windows")
    }

    it("keeps the representative on the calendar anchor") {
      sql("CREATE TABLE pra_days(day INT) USING DELTA")
      sql("INSERT INTO pra_days VALUES (20240101),(20240102)")
      sql("CREATE TABLE pra_people(subject STRING) USING DELTA")
      sql("INSERT INTO pra_people VALUES ('a'),('b')")
      val b = dates("pra_days", ",c.code", s"CROSS JOIN ${spelling("pra_codes")}")
      val q = s"""WITH bounds AS ($b), persons AS (SELECT * FROM pra_people)
         |SELECT subject,d,yr,code,rank() OVER (PARTITION BY subject,ref ORDER BY d) r
         |FROM persons CROSS JOIN bounds""".stripMargin
      reordered("pra_mv", q, "pra_codes", "clocked_group_period")
    }

    it("widens the full running grid on a bound change") {
      sql("CREATE TABLE prd_blue(d INT,v INT,tag STRING) USING DELTA")
      sql("INSERT INTO prd_blue VALUES (5,1,'z')")
      val bounds = s"""SELECT cast(count(if(cast(v AS BINARY)=X'41',1,NULL)) AS INT) first_day
        |FROM (SELECT DISTINCT $label AS v FROM entries)""".stripMargin
      reordered("prc_mv", grid("prc_red", "prd_blue", bounds), "prc_red", "calendar_grid_repair")
    }
  }
}
