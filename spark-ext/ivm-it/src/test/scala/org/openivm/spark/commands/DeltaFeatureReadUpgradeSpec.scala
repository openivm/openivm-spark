package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.DataFrame
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.Try

class DeltaFeatureReadUpgradeSpec extends IvmParitySpecBase("delta-feature-read-upgrade") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.deltaInputs.skipChangeCommits.databases" -> "dfr_raw",
    "spark.openivm.stateSync.uri"                           -> new File(warehouseDir, "state-sync").toURI.toString,
    "spark.openivm.stateSync.async.enabled"                 -> "false",
    "spark.databricks.delta.stats.collect"                  -> "true",
    "spark.databricks.delta.schema.typeCheck.enabled"       -> "false",
    "spark.sql.catalogImplementation"                       -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  private def compare(actual: DataFrame, expected: DataFrame): String = {
    val extra   = actual.exceptAll(expected).collect().toSeq
    val missing = expected.exceptAll(actual).collect().toSeq
    if (extra.isEmpty && missing.isEmpty) "exact" else s"extra=$extra missing=$missing"
  }

  private def upgrade(
      feature: String,
      clause: String,
      initialProperties: String = "",
      applyUpgrade: Boolean = true
  ): Unit = {
    sql("CREATE DATABASE IF NOT EXISTS dfr_raw").collect()
    sql("CREATE DATABASE IF NOT EXISTS dfr_exact").collect()
    val sources = Seq("raw", "exact").map(mode => s"dfr_$mode.$feature")
    val targets = sources.flatMap { source =>
      sql(
        s"CREATE TABLE $source (id BIGINT, v INT) USING DELTA " +
          s"TBLPROPERTIES ('delta.enableDeletionVectors'='false'$initialProperties)"
      ).collect()
      sql(s"INSERT INTO $source VALUES (1, 10), (2, 20)").collect()
      val body       = s"SELECT id, v FROM $source"
      val viewPrefix = source.replace('.', '_')
      Seq("strict" -> " REFRESH POLICY INCREMENTAL STRICT", "auto" -> "").map { case (policy, ref) =>
        val view   = s"${viewPrefix}_$policy"
        val create = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view$ref AS $body"
        sql(create).collect()
        assertMvCorrect(view, body)
        (view, create, body)
      }
    }
    def verify(label: String): Seq[String] = targets.flatMap { case (view, create, body) =>
      val from     = mvDataVersion(view)
      val path     = mvDataLocation(view)
      val restate  = Try(sql(create).collect().toSeq)
      val refresh  = restate.flatMap(_ => Try(sql(s"REFRESH MATERIALIZED VIEW $view").collect().toSeq))
      val to       = mvDataVersion(view)
      val expected = sql(body)
      val cols     = expected.columns.toSeq
      val baseline = spark.read.format("delta").option("versionAsOf", from).load(path).selectExpr(cols: _*)
      val bag      = compare(spark.table(view).selectExpr(cols: _*), expected)
      val signed =
        if (to == from) compare(baseline, expected)
        else {
          val cdf = spark.read
            .format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", from + 1)
            .option("endingVersion", to)
            .load(path)
          def images(kinds: String): DataFrame = cdf.where(s"_change_type IN ($kinds)").selectExpr(cols: _*)
          compare(
            baseline.union(images("'insert','update_postimage'")),
            expected.union(images("'delete','update_preimage'"))
          )
        }
      if (refresh.isFailure || bag != "exact" || signed != "exact")
        Some(
          s"$label: $view restated=${restate.isSuccess} refresh=$refresh target=$from->$to bag=$bag signed-CDF=$signed"
        )
      else None
    }
    if (applyUpgrade) sources.foreach(source => sql(s"ALTER TABLE $source $clause").collect())
    val ddlFailures = verify(if (applyUpgrade) s"after $clause" else "with feature enabled")
    sources.foreach(source => sql(s"INSERT INTO $source (id, v) VALUES (3, 30)").collect())
    restartSpark(extraSparkConf)
    val dataFailures = verify("after append and cold CREATE IF NOT EXISTS")
    val failures     = ddlFailures ++ dataFailures
    assert(failures.isEmpty, failures.mkString("\n"))
  }

  it("keeps V2 checkpoint enablement exact") {
    upgrade("v2", "SET TBLPROPERTIES ('delta.checkpointPolicy'='v2')")
  }

  it("keeps V2 checkpoint policy-only changes exact when the feature is already present") {
    upgrade(
      "v2existing",
      "SET TBLPROPERTIES ('delta.checkpointPolicy'='v2')",
      ", 'delta.feature.v2Checkpoint'='supported'"
    )
  }

  it("keeps timestamp NTZ feature activation exact before any timestamp columns exist") {
    upgrade("ntzfeature", "SET TBLPROPERTIES ('delta.feature.timestampNtz'='supported')")
  }

  it("keeps an unread timestamp NTZ addition exact when the feature is already present") {
    upgrade("ntz", "ADD COLUMNS (t TIMESTAMP_NTZ)", ", 'delta.feature.timestampNtz'='supported'")
  }

  it("keeps a row-tracked source exact") {
    upgrade(
      "rowTracking",
      "",
      ", 'delta.enableRowTracking'='true'",
      applyUpgrade = false
    )
  }

  it("keeps domain-metadata feature activation exact") {
    upgrade("domainMetadata", "SET TBLPROPERTIES ('delta.feature.domainMetadata'='supported')")
  }

  it("keeps type-widening enablement exact with no type changes") {
    if (!spark.version.startsWith("4.1")) cancel("type widening is unavailable on pinned Delta 3.2")
    upgrade("widening", "SET TBLPROPERTIES ('delta.enableTypeWidening'='true')")
  }

  it("keeps an unread VARIANT addition exact") {
    if (!spark.version.startsWith("4.1")) cancel("variant is unavailable on Spark 3.5")
    upgrade("variant", "ADD COLUMNS (doc VARIANT)")
  }

  it("keeps column-mapping enablement exact") {
    val mappingUpgrade =
      if (spark.version.startsWith("3.5"))
        "SET TBLPROPERTIES ('delta.columnMapping.mode'='name', 'delta.minReaderVersion'='2', 'delta.minWriterVersion'='5')"
      else "SET TBLPROPERTIES ('delta.columnMapping.mode'='name')"
    upgrade("mapping", mappingUpgrade)
  }

  it("keeps an unread collation addition exact") {
    if (!spark.version.startsWith("4.1")) cancel("collation is unavailable on Spark 3.5")
    upgrade("collation", "ADD COLUMNS (label STRING COLLATE UTF8_LCASE)")
  }
}
