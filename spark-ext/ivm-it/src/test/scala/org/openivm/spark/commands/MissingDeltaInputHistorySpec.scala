package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.delta.actions.AddCDCFile
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  RefreshPolicy,
  RetainedDeltaRows
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.FileNotFoundException

class MissingDeltaInputHistorySpec extends IvmParitySpecBase("missing-delta-input-history") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"              -> "UTC",
    FeatureGate.StrictRepairEnabledKey        -> "false",
    FeatureGate.StateSyncAsyncEnabledKey      -> "false",
    "spark.hadoop.fs.file.impl"               -> classOf[InventoryLookupFileSystem].getName,
    "spark.hadoop.fs.file.impl.disable.cache" -> "true"
  )

  private val queryHash = "0123456789abcdef0123456789abcdef"

  private def withoutFile(path: String)(body: => Unit): Unit = {
    val conf = spark.sparkContext.hadoopConfiguration
    conf.set("inventory.retired.file", new Path(path).getName)
    try body
    finally conf.unset("inventory.retired.file")
  }

  private def assertCurrent(mv: String, query: String): Unit = {
    val id       = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    val meta     = MvCatalog.lookup(spark, id).get
    val micros   = DateTimeUtils.instantToMicros(ClockedCdf.recordedInstant(meta).get)
    val expected = query.replace("current_timestamp()", s"timestamp_micros($micros)")
    assertMvCorrect(mv, expected)
  }

  private def progress(mv: String): (Long, MvMetadata, Map[String, Long], Any, Vector[String]) = {
    val id   = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    val meta = MvCatalog.lookup(spark, id).get
    val name = MvCommandHelper.metaName(meta.name)
    (
      mvDataVersion(mv),
      meta,
      CdfWatermarkCatalog.getAll(spark, name, meta.sourceTables),
      RetainedDeltaRows.pending(spark, name),
      spark.table(mv).collect().iterator.map(_.toString).toVector.sorted
    )
  }

  private def sourceVersion(mv: String, table: String): Long =
    progress(mv)._3.collectFirst {
      case (source, version) if source.substring(source.lastIndexOf('.') + 1).equalsIgnoreCase(table) => version
    }.get
  private def hasMissingFile(error: Throwable): Boolean =
    Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).exists(_.isInstanceOf[FileNotFoundException])

  private def scenario(name: String, mode: String, strict: Boolean): Unit = {
    val driver = s"mdh_${name}_driver"
    val lookup = s"mdh_${name}_lookup"
    val mv     = s"mdh_${name}_mv"
    val policy = if (strict) " REFRESH POLICY INCREMENTAL STRICT" else ""
    val query =
      s"""WITH cutoff AS (SELECT current_timestamp() ts),
         |events AS (SELECT e.* FROM $driver e CROSS JOIN cutoff WHERE e.occurred <= cutoff.ts),
         |states AS (SELECT *,lead(n) OVER (PARTITION BY resource ORDER BY n,struct(*)) AS following FROM events)
         |SELECT coalesce(resource,'-') k,n,following,o.tag FROM states s
         |LEFT JOIN (SELECT id,max(tag) tag FROM $lookup GROUP BY id) o ON s.owner=o.id""".stripMargin
    val subscribed = query.replace(
      s"$lookup GROUP BY",
      s"$lookup WITH ('changeFeedMode'='$mode','skipChangeCommits'='false') GROUP BY"
    )

    sql(s"CREATE TABLE $driver(resource STRING,n INT,occurred TIMESTAMP,owner STRING) USING DELTA")
    sql(s"INSERT INTO $driver VALUES ('r',1,TIMESTAMP '2024-01-01','x'),('r',2,TIMESTAMP '2024-01-02','x')")
    sql(s"CREATE TABLE $lookup(id STRING,tag STRING) USING DELTA")
    sql(s"INSERT INTO $lookup VALUES ('x','A'),('y','B')")
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$queryHash')$policy AS $subscribed"
    )
    assertCurrent(mv, query)

    val sourceStart = sourceVersion(mv, lookup)
    val log         = DeltaTableVersion.deltaLogOption(spark, lookup).get
    val oldFiles    = spark.table(lookup).inputFiles.toSet
    sql(s"UPDATE $lookup SET tag='C' WHERE id='x'")
    val updateVersion = log.update().version
    val required =
      if (mode == "cdf") {
        val relative = log
          .getChanges(updateVersion, failOnDataLoss = true)
          .next()
          ._2
          .collectFirst { case file: AddCDCFile =>
            file.path
          }
          .get
        new Path(log.dataPath, relative).toString
      } else oldFiles.toSeq.sorted.head
    sql(s"OPTIMIZE $lookup").collect()
    val lite = if (spark.version.startsWith("4.")) " LITE" else ""
    sql(s"VACUUM $lookup$lite RETAIN 168 HOURS").collect()
    val sourceEnd   = log.update().version
    val retiredName = new Path(required).getName
    spark.table(lookup).inputFiles.map(path => new Path(path).getName) should not contain retiredName
    val requiredPath = new Path(required)
    requiredPath.getFileSystem(spark.sparkContext.hadoopConfiguration).getFileStatus(requiredPath).isFile shouldBe true

    val before = progress(mv)
    withoutFile(required) {
      if (strict) {
        val error = intercept[Exception](refreshMv(mv))
        hasMissingFile(error) shouldBe true
        error.getMessage should include("Delta input history is unavailable")
        error.getMessage should include("input")
        error.getMessage should include(s"($sourceStart,$sourceEnd]")
        error.getMessage should include(retiredName)
        error.getMessage should include(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY AUTO")
        progress(mv) shouldBe before
      } else {
        refreshMv(mv)
      }
    }

    if (strict) {
      val beforePolicyChange = progress(mv)
      sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY AUTO")
      val afterPolicyChange = progress(mv)
      afterPolicyChange._1 shouldBe beforePolicyChange._1
      afterPolicyChange._3 shouldBe beforePolicyChange._3
      afterPolicyChange._4 shouldBe beforePolicyChange._4
      afterPolicyChange._5 shouldBe beforePolicyChange._5
      afterPolicyChange._2.refreshPolicy shouldBe RefreshPolicy.Auto
      withoutFile(required) { refreshMv(mv) }
    }
    val after = progress(mv)
    sourceVersion(mv, lookup) shouldBe sourceEnd
    after._1 should be > before._1
    after._5 should not be before._5
    assertCurrent(mv, query)
    sql(s"INSERT INTO $driver VALUES ('r',3,TIMESTAMP '2024-01-03','y')")
    refreshMv(mv)
    assertCurrent(mv, query)
    refreshMv(mv)
    assertCurrent(mv, query)
  }

  private def projectionScenario(name: String, mode: String): Unit = {
    val source = s"mdh_${name}_source"
    val mv     = s"mdh_${name}_mv"
    val query  = s"SELECT id,k FROM $source"
    val input  = s"SELECT id,k FROM $source WITH ('changeFeedMode'='$mode','skipChangeCommits'='false')"

    sql(s"CREATE TABLE $source (id INT, k STRING) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1,'a'),(2,'b')")
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$queryHash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $input"
    )
    assertMvCorrect(mv, query)

    val sourceStart = sourceVersion(mv, source)
    val log         = DeltaTableVersion.deltaLogOption(spark, source).get
    val oldFiles    = spark.table(source).inputFiles.toSet
    sql(s"UPDATE $source SET k='c' WHERE id=2")
    val updateVersion = log.update().version
    val required =
      if (mode == "cdf") {
        val relative = log
          .getChanges(updateVersion, failOnDataLoss = true)
          .next()
          ._2
          .collectFirst { case file: AddCDCFile => file.path }
          .get
        new Path(log.dataPath, relative).toString
      } else oldFiles.toSeq.sorted.head
    sql(s"OPTIMIZE $source").collect()
    val lite = if (spark.version.startsWith("4.")) " LITE" else ""
    sql(s"VACUUM $source$lite RETAIN 168 HOURS").collect()
    val sourceEnd = log.update().version
    val before    = progress(mv)

    withoutFile(required) {
      val error = intercept[Exception](refreshMv(mv))
      hasMissingFile(error) shouldBe true
      error.getMessage should include("Delta input history is unavailable")
      progress(mv) shouldBe before

      sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY AUTO")
      val afterPolicyChange = progress(mv)
      afterPolicyChange._1 shouldBe before._1
      afterPolicyChange._3 shouldBe before._3
      afterPolicyChange._4 shouldBe before._4
      afterPolicyChange._5 shouldBe before._5
      afterPolicyChange._2.refreshPolicy shouldBe RefreshPolicy.Auto

      refreshMv(mv)
      sourceVersion(mv, source) shouldBe sourceEnd
      assertMvCorrect(mv, query)

      sql(s"INSERT INTO $source VALUES (3,'d')")
      refreshMv(mv)
      assertMvCorrect(mv, query)
      refreshMv(mv)
      assertMvCorrect(mv, query)
    }
    sourceStart should be < sourceEnd
  }

  it("recovers marked direct projections from missing CDF and log files") {
    projectionScenario("projection_cdf", "cdf")
    projectionScenario("projection_log", "log")
  }

  it("refuses missing required CDF and log history under STRICT without advancing state") {
    scenario("strict_cdf", "cdf", strict = true)
    scenario("strict_log", "log", strict = true)
  }

  it("rebuilds AUTO from current pinned snapshots when required history is missing") {
    scenario("auto_cdf", "cdf", strict = false)
    scenario("auto_log", "log", strict = false)
  }
}
