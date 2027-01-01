package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.Try

class DeltaFeatureTargetCheckpointSpec extends IvmParitySpecBase("delta-feature-target-checkpoint") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.deltaInputs.skipChangeCommits.databases" -> "dft_raw",
    "spark.openivm.stateSync.uri"                           -> new File(warehouseDir, "state-sync").toURI.toString,
    "spark.openivm.stateSync.async.enabled"                 -> "false",
    "spark.databricks.delta.stats.collect"                  -> "true",
    "spark.sql.catalogImplementation"                       -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  private def compare(actual: DataFrame, expected: DataFrame): String = {
    val extra   = actual.exceptAll(expected).collect().toSeq
    val missing = expected.exceptAll(actual).collect().toSeq
    if (extra.isEmpty && missing.isEmpty) "exact" else s"extra=$extra missing=$missing"
  }

  private def verify(view: String, create: String, expectedSql: String, restart: Boolean): Unit = {
    val path  = mvDataLocation(view)
    val start = mvDataVersion(view)
    if (restart) restartSpark(extraSparkConf)
    val restate  = Try(sql(create).collect().toSeq)
    val refresh  = restate.flatMap(_ => Try(sql(s"REFRESH MATERIALIZED VIEW $view").collect().toSeq))
    val end      = mvDataVersion(view)
    val expected = sql(expectedSql)
    val cols     = expected.columns.toSeq
    val before   = spark.read.format("delta").option("versionAsOf", start).load(path).selectExpr(cols: _*)
    val bag      = compare(spark.table(view).selectExpr(cols: _*), expected)
    val signed =
      if (end == start) compare(before, expected)
      else {
        val feed = spark.read
          .format("delta")
          .option("readChangeFeed", "true")
          .option("startingVersion", start + 1)
          .option("endingVersion", end)
          .load(path)
        def image(kinds: String): DataFrame = feed.where(s"_change_type IN ($kinds)").selectExpr(cols: _*)
        compare(before.union(image("'insert','update_postimage'")), expected.union(image("'delete','update_preimage'")))
      }
    withClue(s"$view restated=${restate.isSuccess} refresh=$refresh target=$start->$end bag=$bag signed-CDF=$signed") {
      refresh.isSuccess shouldBe true
      end shouldBe start
      bag shouldBe "exact"
      signed shouldBe "exact"
    }
  }

  it("keeps target checkpoint-policy changes maintenance-only on strict and auto views") {
    val source = "dft_checkpoint_source"
    sql(s"CREATE TABLE $source (id BIGINT, v INT) USING DELTA").collect()
    sql(s"INSERT INTO $source VALUES (1,10),(2,20)").collect()
    val body = s"SELECT id, v FROM $source"
    val views = Seq("strict" -> " REFRESH POLICY INCREMENTAL STRICT", "auto" -> "").map { case (name, policy) =>
      val view   = s"dft_checkpoint_$name"
      val create = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view$policy AS $body"
      sql(create).collect()
      assertMvCorrect(view, body)
      view -> create
    }

    views.foreach { case (view, create) =>
      sql(s"ALTER TABLE $view SET TBLPROPERTIES ('delta.checkpointInterval'='12')").collect()
      verify(view, create, body, restart = false)
      sql(s"ALTER TABLE $view SET TBLPROPERTIES ('delta.checkpointPolicy'='v2')").collect()
    }
    views.zipWithIndex.foreach { case ((view, create), i) =>
      verify(view, create, body, restart = i == 0)
    }

    append(source, views, body, 3, resume = false)
    append(source, views, body, 4, resume = true)
  }

  private def append(source: String, views: Seq[(String, String)], body: String, id: Int, resume: Boolean): Unit = {
    val before = views.map { case (view, _) => view -> mvDataVersion(view) }.toMap
    sql(s"INSERT INTO $source VALUES ($id,${id * 10})").collect()
    views.zipWithIndex.foreach { case ((view, create), i) =>
      if (i == 0 && !resume) restartSpark(extraSparkConf)
      sql(create).collect()
      if (resume) sql(s"ALTER MATERIALIZED VIEW $view RESUME INPUTS FROM CURRENT SNAPSHOT").collect()
      else sql(s"REFRESH MATERIALIZED VIEW $view").collect()
      assertMvCorrect(view, body)
      val log = DeltaLog.forTable(spark, mvDataLocation(view))
      log.update().metadata.configuration("delta.checkpointPolicy") shouldBe "v2"
      val feed = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", before(view) + 1)
        .option("endingVersion", mvDataVersion(view))
        .load(mvDataLocation(view))
      val actual = feed.selectExpr(
        "id",
        "v",
        "CASE WHEN _change_type IN ('delete','update_preimage') THEN -1 ELSE 1 END AS sign"
      )
      val expected = sql(s"SELECT ${id}L AS id, ${id * 10} AS v, 1 AS sign")
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    }
  }

  it("refuses a different new reader feature in the same commit as a target checkpoint upgrade") {
    val source = "dft_mixed_source"
    val view   = "dft_mixed_view"
    val body   = s"SELECT id, v FROM $source"
    sql(s"CREATE TABLE $source (id BIGINT, v INT) USING DELTA").collect()
    sql(s"INSERT INTO $source VALUES (1,10)").collect()
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body").collect()
    sql(
      s"ALTER TABLE $view SET TBLPROPERTIES ('delta.checkpointPolicy'='v2', 'delta.feature.timestampNtz'='supported')"
    ).collect()
    val altered = mvDataVersion(view)
    sql(s"INSERT INTO $source VALUES (2,20)").collect()

    val refused = intercept[DeltaInputRefresh.UnprovenTarget](sql(s"REFRESH MATERIALIZED VIEW $view").collect())
    refused.reason shouldBe "target_maintenance_unproven"
    mvDataVersion(view) shouldBe altered
    assertMvCorrect(view, s"$body WHERE id = 1")
  }
}
