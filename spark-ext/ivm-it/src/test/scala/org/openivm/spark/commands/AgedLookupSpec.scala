package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  RetainedDeltaRows
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class AgedLookupSpec extends IvmParitySpecBase("aged-lookup") with CdfMode with CdfAgeFixture {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey      -> "false",
    FeatureGate.StrictRepairEnabledKey        -> "false",
    "spark.sql.session.timeZone"              -> "UTC",
    "spark.hadoop.fs.file.impl"               -> classOf[InventoryLookupFileSystem].getName,
    "spark.hadoop.fs.file.impl.disable.cache" -> "true"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private final class Lookup(label: String, mode: String, policy: String) {
    val driver = s"al_${label}_driver"
    val lookup = s"al_${label}_tags"
    val view   = s"al_${label}_mv"
    val body = s"""WITH cutoff AS (SELECT current_timestamp() ts),
       |events AS (SELECT d.* FROM $driver d CROSS JOIN cutoff WHERE d.occurred <= cutoff.ts),
       |states AS (SELECT *, lead(n) OVER (PARTITION BY resource ORDER BY n, struct(*)) AS following FROM events)
       |SELECT coalesce(resource,'-') k, n, following, t.tag FROM states s
       |LEFT JOIN (SELECT id, max(tag) tag FROM $lookup GROUP BY id) t ON s.owner=t.id""".stripMargin
    private val query =
      if (mode == "global") body
      else
        body.replace(lookup, s"$lookup WITH ('changeFeedMode'='$mode','skipChangeCommits'='false')")

    sql(s"CREATE TABLE $driver (resource STRING, n INT, occurred TIMESTAMP, owner STRING) USING DELTA")
    sql(s"INSERT INTO $driver VALUES ('r',1,TIMESTAMP '2024-01-01','x'), ('r',2,TIMESTAMP '2024-01-02','y')")
    sql(s"CREATE TABLE $lookup (id STRING, tag STRING) USING DELTA")
    sql(s"INSERT INTO $lookup VALUES ('x','A'), ('y','B')")
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

    private def meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
    private def name = MvCommandHelper.metaName(meta.name)
    def pending      = RetainedDeltaRows.pending(spark, name)
    def progress     = (mvDataVersion(view), meta, CdfWatermarkCatalog.getAll(spark, name, meta.sourceTables), pending)
    def append(n: Int): Unit =
      sql(s"INSERT INTO $driver VALUES ('r',$n,TIMESTAMP '2024-01-0$n','y')").collect()
    def change(): String = {
      ageCommits(lookup)
      val old = spark.table(lookup).inputFiles.toSet
      sql(s"UPDATE $lookup SET tag='C' WHERE id='y'")
      append(4)
      (old -- spark.table(lookup).inputFiles.toSet).head
    }
    def refresh(): (String, String) = {
      val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      row.getAs[String]("outcome") -> row.getAs[String]("reason")
    }
    def check(rebuilt: Boolean = false): Unit = {
      val result = refresh()
      if (rebuilt) result shouldBe ("correctness_repair_executed" -> "delta_input_history_rebuilt")
      else {
        result._1 shouldBe "incremental_executed"
        if (mode != "global") result._2 shouldBe "clocked_window_partition"
      }
      pending shouldBe empty
      val micros = DateTimeUtils.instantToMicros(ClockedCdf.recordedInstant(meta).get)
      assertMvCorrect(view, body.replace("current_timestamp()", s"timestamp_micros($micros)"))
      val versions = meta.sourceTables.map(t => t -> DeltaTableVersion.requireLatest(spark, t)).toMap
      meta.changeWatermarks shouldBe versions.map { case (t, v) => t -> ChangeWatermark.DeltaVersion(v) }
      // A quiet global input needs only its committed CREATE watermark.
      if (mode != "global") progress._3 shouldBe versions
    }
  }

  for (
    (mode, policy) <- Seq("cdf", "log").flatMap(m => Seq(m -> "AUTO", m -> "INCREMENTAL STRICT")) :+
      ("global" -> "INCREMENTAL STRICT")
  ) {
    it(s"uses the old $mode lookup image after a quiet week with a fresh change under $policy") {
      val input = new Lookup(s"${mode}_${policy.take(3).toLowerCase(java.util.Locale.ROOT)}", mode, policy)
      input.append(3)
      input.check()
      input.change()
      input.check()
      input.append(5)
      input.check()
    }
  }

  private def without(file: String)(body: => Unit): Unit = {
    val conf = spark.sparkContext.hadoopConfiguration
    conf.set("inventory.retired.file", new Path(file).getName)
    try body
    finally conf.unset("inventory.retired.file")
  }

  it("proves a required aged winner before preparing the write and preserves its replacement bytes") {
    val table = "al_winner"
    val view  = "al_winner_mv"
    def latest(input: String) =
      s"""WITH p AS (SELECT max(part) AS part FROM $input),
         |s AS (SELECT a.part, max(a.stamp) AS stamp FROM $input a JOIN p ON a.part=p.part GROUP BY a.part)
         |SELECT DISTINCT t.id, hex(t.note) AS payload FROM $input t
         |JOIN s ON t.part=s.part AND t.stamp=s.stamp WHERE t.id>0""".stripMargin
    val body = latest(s"default.$table WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')")
    sql(s"CREATE TABLE $table (part INT, stamp INT, id INT, note STRING) USING DELTA")
    sql(s"INSERT INTO $table VALUES (1,1,1,CAST(X'80' AS STRING))")
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $body"
    )
    def refresh() = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    val old       = spark.table(table).inputFiles.toSet
    val saved     = MvCatalog.lookup(spark, TableIdentifier(view)).get
    ageCommits(table)
    sql(s"UPDATE $table SET note=CAST(X'FF' AS STRING) WHERE id=1")
    val retired = (old -- spark.table(table).inputFiles.toSet).head
    without(retired) {
      intercept[Exception](refresh()).getMessage should include("Delta input history is unavailable")
      RetainedDeltaRows.pending(spark, MvCommandHelper.metaName(saved.name)) shouldBe empty
      MvCatalog.lookup(spark, TableIdentifier(view)).get shouldBe saved
      mvDataVersion(view) shouldBe saved.lastVersion
    }
    val result = refresh()
    result.getAs[String]("outcome") shouldBe "incremental_executed"
    result.getAs[String]("reason") shouldBe "latest_distinct_snapshot"
    assertMvCorrect(view, latest(table))
  }

  it("refuses a missing old lookup before any intent and then allows AUTO repair") {
    val input   = new Lookup("lost", "cdf", "INCREMENTAL STRICT")
    val retired = input.change()
    val before  = input.progress
    without(retired) {
      val failure = intercept[Exception](input.refresh())
      failure.getMessage should (include("Delta input history is unavailable") and include(input.lookup))
      input.progress shouldBe before
      input.pending shouldBe empty
      sql(s"ALTER MATERIALIZED VIEW ${input.view} SET REFRESH POLICY AUTO")
      input.check(rebuilt = true)
    }
  }

  it("repairs an old-image gap only over a matching unwritten clocked intent") {
    val input   = new Lookup("pending", "cdf", "AUTO")
    val retired = input.change()
    val saved   = spark.experimental.extraOptimizations
    spark.experimental.extraOptimizations = saved :+ new Rule[LogicalPlan] {
      override def apply(plan: LogicalPlan): LogicalPlan = {
        if (SparkSession.active.conf.getOption("spark.databricks.delta.write.txnAppId").nonEmpty)
          throw new IllegalStateException("stop before committing the prepared lookup")
        plan
      }
    }
    try intercept[IllegalStateException](input.refresh()).getMessage should include("stop before committing")
    finally spark.experimental.extraOptimizations = saved
    val intent = input.pending.get
    val meta   = input.progress._2
    val name   = MvCommandHelper.metaName(meta.name)
    input.progress._1 shouldBe meta.lastVersion
    without(retired) {
      val other = intent.replace(meta.properties(MvMetadata.TargetDeltaTableIdKey), "other")
      RetainedDeltaRows.prepare(spark, name, other)
      intercept[Exception](input.refresh()).getMessage should include("a retained-state write is pending")
      input.pending shouldBe Some(other)
      RetainedDeltaRows.prepare(spark, name, intent)
      input.check(rebuilt = true)
    }
  }
}
