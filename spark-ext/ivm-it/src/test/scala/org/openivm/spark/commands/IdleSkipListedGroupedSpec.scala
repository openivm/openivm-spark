package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class IdleSkipListedGroupedSpec extends IvmParitySpecBase("idle-skip-listed-grouped") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed" -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                              -> "false"
  )

  private val database = "isg_group_skip_db"
  private val left     = s"$database.left_input"
  private val right    = s"$database.right_input"
  private val strict   = "isg_group_skip_strict"
  private val auto     = "isg_group_skip_auto"
  private val guard    = "isg_group_skip_auto_guard"
  private val hash     = "0123456789abcdef0123456789abcdef"
  private val baseline = 9L

  private def metadata(view: String) = MvCatalog.lookup(spark, TableIdentifier(view)).get

  private def marks(view: String): Map[String, Long] = {
    val meta = metadata(view)
    CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(meta.name), meta.sourceTables)
  }

  private def body: String =
    s"SELECT s.k AS sk, SUM(s.v) AS total, COUNT(*) AS n FROM $left s INNER JOIN $right r ON s.k=r.k GROUP BY s.k"

  private def create(view: String, policy: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view " +
        s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY $policy AS $body"
    ).collect()

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome")

  private def seed(table: String): Unit = {
    sql(s"CREATE TABLE $table (uid INT, k INT, v INT) USING DELTA").collect()
    sql(s"INSERT INTO $table VALUES (1,1,10),(2,1,10),(3,2,20),(4,NULL,40),(5,3,30),(6,5,50)").collect()
    sql(s"INSERT INTO $table VALUES (7,7,70),(8,8,80),(9,9,90),(10,9,90)").collect()
    (3L to baseline).foreach(version =>
      sql(s"ALTER TABLE $table SET TBLPROPERTIES ('probe.seed'='$version')").collect()
    )
    DeltaTableVersion.requireLatest(spark, table) shouldBe baseline
  }

  private def age(table: String): Unit = {
    val old = System.currentTimeMillis() - 31L * 24 * 60 * 60 * 1000
    new File(DeltaTableVersion.requireSnapshot(spark, table).deltaLog.logPath.toUri)
      .listFiles()
      .filter(file => file.isFile && !file.getName.startsWith("."))
      .foreach(file => file.setLastModified(old) shouldBe true)
  }

  private def change(table: String, step: Int, isLeft: Boolean): Unit = {
    val rows = step match {
      case 10 if isLeft => "(1,2,11,0),(3,2,20,1),(11,4,44,0),(4,1,41,0)"
      case 10           => "(1,4,111,0),(3,2,20,1),(11,6,66,0),(4,1,140,0)"
      case 11 if isLeft => "(2,NULL,22,0),(5,3,30,1),(3,2,21,0)"
      case 11           => "(2,4,222,0),(5,3,30,1),(3,2,121,0)"
      case 12 if isLeft => "(3,1,31,0),(6,5,50,1),(5,3,33,0)"
      case 12           => "(3,NULL,131,0),(6,5,50,1),(5,3,133,0)"
    }
    sql(
      s"MERGE INTO $table AS t USING (SELECT * FROM VALUES $rows AS x(uid,k,v,d)) AS x ON t.uid=x.uid " +
        "WHEN MATCHED AND x.d=1 THEN DELETE WHEN MATCHED THEN UPDATE SET k=x.k,v=x.v " +
        "WHEN NOT MATCHED THEN INSERT (uid,k,v) VALUES (x.uid,x.k,x.v)"
    ).collect()
    DeltaTableVersion.requireLatest(spark, table) shouldBe step.toLong
  }

  private def confirmExpiredBaseline(table: String): Unit = {
    val log = DeltaTableVersion.requireSnapshot(spark, table).deltaLog
    new File(new File(log.logPath.toUri), f"$baseline%020d.json").exists() shouldBe false
    intercept[Exception](log.getSnapshotAt(baseline))
    log.getChanges(10L, failOnDataLoss = true).map(_._1).toList shouldBe List(10L, 11L, 12L)
  }

  it("keeps the accepted grouped bag for STRICT and AUTO, and refuses an unsafe AUTO rebuild") {
    sql(s"CREATE DATABASE $database").collect()
    seed(left)
    seed(right)
    val key = FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey
    spark.conf.set(key, database)
    try {
      create(strict, "INCREMENTAL STRICT")
      create(auto, "AUTO")
      create(guard, "AUTO")
    } finally spark.conf.unset(key)

    val initial = spark.sql(body)
    val prior   = s"${strict}_prior"
    spark
      .createDataFrame(spark.sparkContext.parallelize(initial.collect().toSeq), initial.schema)
      .createOrReplaceTempView(prior)
    val priorQuery = s"SELECT * FROM $prior"
    Seq(strict, auto, guard).foreach(view => assertMvCorrect(view, priorQuery))

    age(left)
    age(right)
    DeltaLog.clearCache()
    Seq(strict, auto, guard).foreach(view => refresh(view) shouldBe "no_pending_deltas")
    val beforeTarget = Map(strict -> mvDataVersion(strict), auto -> mvDataVersion(auto))

    for (step <- 10 to 12) {
      change(left, step, isLeft = true)
      change(right, step, isLeft = false)
    }
    DeltaLog.clearCache()
    confirmExpiredBaseline(left)
    confirmExpiredBaseline(right)

    Seq(strict, auto).foreach { view =>
      withClue(s"$view: ") {
        refresh(view) shouldBe "noop_fast_exit"
        assertMvCorrect(view, priorQuery)
        marks(view).values.toSet shouldBe Set(12L)
        mvDataVersion(view) shouldBe beforeTarget(view)
        refresh(view) shouldBe "no_pending_deltas"
        assertMvCorrect(view, priorQuery)
      }
    }

    val guardLocation = metadata(guard).location
    CommandLocalState.withDmlBypass {
      sql(s"UPDATE delta.`$guardLocation` SET total=total+1 WHERE sk=1").collect()
    }
    val guardTarget  = mvDataVersion(guard)
    val guardMarks   = marks(guard)
    val changedTotal = spark.read.format("delta").load(guardLocation).where("sk=1").select("total").head().getLong(0)
    val refused      = intercept[DeltaInputRefresh.UnprovenTarget](refresh(guard))
    refused.getMessage should include("AUTO cannot rebuild")
    refused.getMessage should include("skipChangeCommits=true")
    mvDataVersion(guard) shouldBe guardTarget
    marks(guard) shouldBe guardMarks
    spark.read.format("delta").load(guardLocation).where("sk=1").select("total").head().getLong(0) shouldBe changedTotal
  }
}
