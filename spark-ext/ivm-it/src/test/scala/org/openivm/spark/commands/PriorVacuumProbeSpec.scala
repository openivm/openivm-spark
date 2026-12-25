package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.plans.logical.Aggregate
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class PriorVacuumProbeSpec extends IvmParitySpecBase("prior-vacuum-probe") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"              -> "UTC",
    FeatureGate.StrictRepairEnabledKey        -> "false",
    FeatureGate.StateSyncAsyncEnabledKey      -> "false",
    "spark.hadoop.fs.file.impl"               -> classOf[InventoryLookupFileSystem].getName,
    "spark.hadoop.fs.file.impl.disable.cache" -> "true"
  )

  private def body(driver: String, side: String, shape: String): String =
    if (shape == "ranked")
      s"""WITH ranked AS (SELECT *,row_number() OVER (PARTITION BY resource ORDER BY n,struct(*)) AS pos FROM $driver),
         |names AS (SELECT *,row_number() OVER (PARTITION BY length(tag) ORDER BY id,tag) AS rn FROM $side)
         |SELECT d.resource,d.pos,o.tag,current_timestamp() AS checked FROM ranked d
         |LEFT JOIN (SELECT id,tag FROM names WHERE rn=1) o ON d.owner=o.id""".stripMargin
    else
      s"""WITH cutoff AS (SELECT current_timestamp() ts),
         |events AS (SELECT e.* FROM $driver e CROSS JOIN cutoff WHERE e.occurred <= cutoff.ts),
         |states AS (SELECT *,lead(n) OVER (PARTITION BY resource ORDER BY n,struct(*)) AS following FROM events)
         |SELECT coalesce(resource,'-') k,n,following,o.tag FROM states s
         |LEFT JOIN (SELECT id,$shape tag FROM $side GROUP BY id) o ON s.owner=o.id""".stripMargin

  private def afterVacuum(side: String)(run: => Unit): Unit = {
    val files = spark.table(side).inputFiles.toSet
    sql(s"OPTIMIZE $side").collect()
    val maintenance = spark.newSession()
    maintenance.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", "1")
    val lite = if (spark.version.startsWith("4.")) " LITE" else ""
    maintenance.sql(s"VACUUM $side$lite RETAIN 168 HOURS").collect()
    val retired = files -- spark.table(side).inputFiles.toSet
    retired should not be empty
    // Model expiry of a retired file without changing retention or the transaction log.
    val conf = spark.sparkContext.hadoopConfiguration
    conf.set("inventory.retired.file", new Path(retired.head).getName)
    try run
    finally conf.unset("inventory.retired.file")
  }

  private def scenario(
      name: String,
      shape: String,
      mode: String,
      policy: String,
      append: Boolean,
      update: Boolean
  ): Unit = {
    val driver = s"pv_${name}_drv"
    val side   = s"pv_${name}_lkp"
    val mv     = s"pv_${name}_mv"
    sql(s"CREATE TABLE $driver(resource STRING,n INT,occurred TIMESTAMP,owner STRING) USING DELTA")
    sql(s"INSERT INTO $driver VALUES ('r',1,TIMESTAMP '2024-01-01','x'),('r',2,TIMESTAMP '2024-01-02','x')")
    sql(s"CREATE TABLE $side(id STRING,tag STRING) USING DELTA")
    sql(s"INSERT INTO $side VALUES ('x','A')")
    sql(s"INSERT INTO $side VALUES ('y','B')")
    val query  = body(driver, side, shape)
    val text   = body(driver, s"$side WITH ('changeFeedMode'='$mode','skipChangeCommits'='false')", shape)
    val clause = if (policy.isEmpty) "" else s" REFRESH POLICY $policy"
    val hash   = "0123456789abcdef0123456789abcdef"
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')$clause AS $text"
    )
    val id = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    def check(): Unit = {
      val meta     = MvCatalog.lookup(spark, id).get
      val micros   = DateTimeUtils.instantToMicros(ClockedCdf.recordedInstant(meta).get)
      val expected = query.replace("current_timestamp()", s"timestamp_micros($micros)")
      val cursors  = CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(meta.name), meta.sourceTables)
      meta.sourceTables.foreach(n =>
        cursors(n) shouldBe DeltaTableVersion.deltaLogOption(spark, n).get.update().version
      )
      spark.table(mv).schema.map(f => f.name -> f.dataType) shouldBe sql(expected).schema.map(f => f.name -> f.dataType)
      assertMvCorrect(mv, expected)
    }
    check()
    if (append) sql(s"INSERT INTO $driver VALUES ('r',3,TIMESTAMP '2024-01-03','y')")
    afterVacuum(side) {
      if (update) sql(s"UPDATE $side SET tag='revised' WHERE id='x'")
      val row = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
      row.getAs[String]("outcome") shouldBe "incremental_executed"
      check()
      refreshMv(mv)
      check()
      sql(s"INSERT INTO $driver VALUES ('r',4,TIMESTAMP '2024-01-04','y')")
      refreshMv(mv)
      check()
    }
  }

  it("refreshes a strict FIRST log lookup after maintenance alone") {
    scenario("first", "first(tag)", "log", policy = "INCREMENTAL", append = false, update = false)
  }
  it("refreshes an AUTO ranked CDF lookup with a concurrent driver append") {
    scenario("rank", "ranked", "cdf", policy = "", append = true, update = false)
  }
  it("compares an integral SUM against the compacted snapshot before an update") {
    scenario("sum", "sum(length(tag))", "cdf", policy = "INCREMENTAL STRICT", append = false, update = true)
  }
  it("repairs an AUTO FIRST CDF lookup when a real correction follows compaction") {
    scenario("changed", "first(tag)", "cdf", policy = "", append = false, update = true)
  }
  it("repairs a strict ranked log lookup when a real correction follows compaction") {
    scenario("rerank", "ranked", "log", policy = "INCREMENTAL STRICT", append = false, update = true)
  }

  it("removes old-only duplicate rows without rewriting a quiet key") {
    sql("CREATE TABLE pv_events(resource STRING,n INT,occurred TIMESTAMP,owner STRING) USING DELTA")
    sql("""INSERT INTO pv_events VALUES ('r',1,TIMESTAMP '2024-01-01','x'),('r',2,TIMESTAMP '2024-01-02','x'),
          |('quiet',1,TIMESTAMP '2024-01-01','y')""".stripMargin)
    sql("CREATE TABLE pv_names(id STRING,tag STRING) USING DELTA")
    sql("INSERT INTO pv_names VALUES ('x','A')")
    sql("INSERT INTO pv_names VALUES ('y','B')")
    def query(side: String) =
      s"SELECT k,tag FROM (${body("pv_events", side, "first(tag)")}) q WHERE tag <> 'gone'"
    val input = "pv_names WITH ('changeFeedMode'='log','skipChangeCommits'='false')"
    sql(s"CREATE MATERIALIZED VIEW pv_dups REFRESH POLICY INCREMENTAL AS ${query(input)}")
    val before = mvDataVersion("pv_dups")
    afterVacuum("pv_names") {
      sql("UPDATE pv_names SET tag='gone' WHERE id='x'")
      refreshMv("pv_dups")
      assertMvCorrect("pv_dups", query("pv_names"))
      val changes = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", before + 1)
        .load(mvDataLocation("pv_dups"))
      changes.select("k", "_change_type").collect().map(r => r.getString(0) -> r.getString(1)).toSeq shouldBe
        Seq("r" -> "delete", "r" -> "delete")
    }
  }

  it("distinguishes integral sums from order-dependent reductions before relocating a lookup") {
    def relocates(sum: String): Boolean =
      sql(s"SELECT k,$sum FROM VALUES (1,2,'a') t(k,n,tag) GROUP BY k").queryExecution.analyzed.collectFirst {
        case a: Aggregate => CompactCdfWrite.orderIndependent(a)
      }.get
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.ansi.enabled" -> "false")) {
      relocates("sum(n)") shouldBe true
      relocates("sum(cast(n AS BIGINT))") shouldBe true
      relocates("sum(cast(n AS FLOAT))") shouldBe false
      relocates("sum(cast(n AS DOUBLE))") shouldBe false
      relocates("try_sum(n)") shouldBe false
    }
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.ansi.enabled" -> "true")) {
      relocates("sum(length(tag))") shouldBe true
      relocates("sum(cast(n AS BIGINT))") shouldBe false
    }
  }
}
