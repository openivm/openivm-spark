package org.openivm.spark.commands

import java.time.Instant

import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.functions.{col, input_file_name, lit}
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CalendarNewDayFileScopeSpec extends IvmParitySpecBase("calendar-new-day-file-scope") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"                   -> "UTC",
    "spark.sql.shuffle.partitions"                 -> "32",
    "spark.sql.adaptive.enabled"                   -> "false",
    "spark.openivm.delta.enableDeletionVectors"    -> "false",
    "spark.databricks.delta.autoCompact.enabled"   -> "false",
    "spark.databricks.delta.optimizeWrite.enabled" -> "false",
    FeatureGate.ProfileRefreshKey                  -> "true"
  )

  for (partitioned <- Seq(false, true))
    it(s"rewrites only expired-day files for composite ranks with date layout $partitioned") {
      val src = s"cndfs_${partitioned}_source"
      val mv  = s"cndfs_${partitioned}_view"
      def at[A](day: Int)(body: => A): A =
        EvaluationClock.withFixedClock(Instant.parse(f"2026-03-$day%02dT00:00:00Z"))(body)
      def query(source: String, clock: String): String =
        s"""SELECT d AS batch,k,id,rank() OVER(PARTITION BY d,k ORDER BY id) r
         |FROM $source WHERE d >= date_sub($clock,7)""".stripMargin
      sql(s"CREATE TABLE $src(d DATE,k INT,id INT) USING DELTA")
      sql(s"""INSERT INTO $src SELECT date_add(DATE '2026-03-01',CAST(id DIV 100 AS INT)),
           |CAST(id % 10 AS INT),CAST(id AS INT) FROM range(800)""".stripMargin)
      val layout = if (partitioned) "PARTITIONED BY (batch)" else ""
      at(8) {
        sql(
          s"""CREATE MATERIALIZED VIEW $mv
           |TBLPROPERTIES ('delta.autoOptimize.optimizeWrite'='false','delta.autoOptimize.autoCompact'='false')
           |$layout REFRESH POLICY INCREMENTAL STRICT AS
           |${query(s"$src WITH ('changeFeedMode'='log','skipChangeCommits'='true')", "current_date()")}""".stripMargin
        ).collect()
      }
      val path        = mvDataLocation(mv)
      val log         = DeltaLog.forTable(spark, new org.apache.hadoop.fs.Path(path))
      val initial     = log.update()
      val txn         = log.startTransaction(None, None)
      val initialRows = spark.read.format("delta").option("versionAsOf", initial.version).load(path)
      val removed     = initial.allFiles.collect().toList.map(_.removeWithTimestamp(dataChange = false))
      val added = txn.writeFiles(initialRows.repartition(32, col("batch"), col("k"))).collect { case file: AddFile =>
        file.copy(dataChange = false)
      }
      txn.commit(removed ++ added, DeltaOperations.Optimize(Nil))
      assertMvCorrect(mv, query(src, "DATE '2026-03-08'"))
      val before        = log.update()
      val old           = spark.read.format("delta").option("versionAsOf", before.version).load(path)
      val originalFiles = before.allFiles.collect().map(_.path).toSet
      val expired       = old.where("batch = DATE '2026-03-01'")
      val touchedNames =
        expired.select(input_file_name()).distinct().collect().map(_.getString(0).split('/').last).toSet
      touchedNames.size should be < originalFiles.size
      sql(s"""INSERT INTO $src SELECT DATE '2026-03-09',CAST(id % 10 AS INT),CAST(id AS INT)
           |FROM range(800,900)""".stripMargin)
      at(9)(refreshMv(mv))
      val expectedRows = query(src, "DATE '2026-03-09'")
      assertMvCorrect(mv, expectedRows)
      val after        = log.update()
      val retained     = after.allFiles.collect().map(_.path).toSet intersect originalFiles
      val removedNames = (originalFiles -- retained).map(_.split('/').last)
      removedNames shouldBe touchedNames
      after.metadata.partitionColumns shouldBe before.metadata.partitionColumns
      after.metadata.configuration shouldBe before.metadata.configuration
      after.protocol shouldBe before.protocol
      val expected = old
        .exceptAll(sql(expectedRows))
        .withColumn("_change_type", lit("delete"))
        .unionByName(sql(expectedRows).exceptAll(old).withColumn("_change_type", lit("insert")))
      val feed = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", before.version + 1)
        .option("endingVersion", after.version)
        .load(path)
        .select("batch", "k", "id", "r", "_change_type")
      feed.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(feed).count() shouldBe 0L
      RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(mv)).map(_.stepName) should contain(
        "calendar_window_new_day"
      )
    }
}
