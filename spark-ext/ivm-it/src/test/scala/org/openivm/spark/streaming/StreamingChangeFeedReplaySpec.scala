package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddCDCFile, AddFile, RemoveFile}
import org.apache.spark.sql.functions.{col, max}
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog}
import org.scalatest.funspec.AnyFunSpec

/** A streaming table that reads a Delta change data feed natively keeps streaming past a commit that changes one file's
  * deletion vector by more rows than Delta's streaming reader can pass inline (delta-io/delta#5662, #525), with the
  * change rows Delta's reader gives that commit.
  */
class StreamingChangeFeedReplaySpec extends AnyFunSpec with StreamingSqlTestSupport {

  // A view reads its inputs' change data feeds and writes its own, as on OneLake.
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.ChangeFeedModeKey -> "cdf")

  // Sixteen 65,536-row containers in one file.
  private val Rows = 1L << 20

  private def load(table: String, deletionVectors: Boolean): Unit = {
    spark
      .sql(
        s"CREATE TABLE $table (id BIGINT, g INT, v BIGINT) USING DELTA TBLPROPERTIES (" +
          s"'delta.enableDeletionVectors' = '$deletionVectors', 'delta.enableChangeDataFeed' = 'true')"
      )
      .collect()
    rows.coalesce(1).write.format("delta").mode("append").saveAsTable(table)
  }

  private def rows: DataFrame = spark.range(0L, Rows).selectExpr("id", "CAST(id % 7 AS INT) AS g", "id * 3 AS v")

  private def tableLog(table: String): DeltaLog = DeltaTableVersion.requireSnapshot(spark, table).deltaLog

  /** The most rows a commit of `log` after `since` without change files changed in one file's stored deletion vector,
    * which Delta's reader passes inline.
    */
  private def inlineRows(log: DeltaLog, since: Long): Long =
    log
      .getChanges(since + 1L, failOnDataLoss = true)
      .filterNot { case (_, actions) => actions.exists(_.isInstanceOf[AddCDCFile]) }
      .map { case (_, actions) =>
        val removed = actions.collect {
          case file: RemoveFile if file.deletionVector != null => file.path -> file.deletionVector.cardinality
        }.toMap
        actions
          .collect {
            case file: AddFile if file.deletionVector != null =>
              removed.get(file.path).fold(0L)(file.deletionVector.cardinality - _)
          }
          .foldLeft(0L)(math.max)
      }
      .foldLeft(0L)(math.max)

  private def feed(target: String, source: String, from: Long, options: String = ""): SqlStreamingStatus =
    createStreamingSql(
      s"""CREATE STREAMING TABLE $target AS
         |SELECT id, g, v, _change_type AS change_type, _commit_version AS commit_version,
         |  _commit_timestamp AS commit_timestamp
         |FROM STREAM $source WITH ('readChangeFeed' = 'true', 'startingVersion' = '$from'$options) AS s""".stripMargin
    )

  private def changes(where: String, kind: String, version: Long): DataFrame =
    rows.where(where).selectExpr("*", s"'$kind' AS change_type", s"CAST($version AS BIGINT) AS commit_version")

  private def assertFeed(target: String, expected: DataFrame): Unit =
    assertFramesBagEqual(spark.table(target).select("id", "g", "v", "change_type", "commit_version"), expected)

  it("streams the change rows of a commit that grows a file's deletion vector past Delta's inline limit") {
    load("scf_src", deletionVectors = true)
    spark.sql("DELETE FROM scf_src WHERE id % 1000 = 7").collect()
    val small  = sourceVersion("scf_src")
    val status = feed("scf_out", "scf_src", small)
    process(status)
    spark.sql("DELETE FROM scf_src WHERE id % 10 = 0").collect()
    val large = sourceVersion("scf_src")
    inlineRows(tableLog("scf_src"), small) should be > 100000L
    process(status)
    assertFeed("scf_out", changes("id % 1000 = 7", "delete", small).union(changes("id % 10 = 0", "delete", large)))
    // The replayed commit carries the timestamp Delta gives its commit, as the commit Delta read does.
    val stamps = spark.table("scf_out").groupBy("commit_version").agg(max("commit_timestamp"))
    stamps.collect().map(row => row.getLong(0) -> row.getTimestamp(1)).toMap shouldBe
      Seq(small, large).map(version => version -> sourceVersionTimestamp("scf_src", version)).toMap
  }

  it("emits a replayed commit once when Delta admits its files across batches between ordinary commits") {
    load("scf_mix", deletionVectors = true)
    spark.sql("DELETE FROM scf_mix WHERE id % 1000 = 7").collect()
    val small  = sourceVersion("scf_mix")
    val status = feed("scf_mix_out", "scf_mix", small, ", 'maxFilesPerTrigger' = '1'")
    process(status)
    spark.sql(s"INSERT INTO scf_mix VALUES ($Rows, ${Rows % 7}, ${Rows * 3})").collect()
    val before = sourceVersion("scf_mix")
    spark.sql("DELETE FROM scf_mix WHERE id % 10 = 0 AND id < " + Rows).collect()
    val large = sourceVersion("scf_mix")
    spark.sql(s"INSERT INTO scf_mix VALUES (${Rows + 1}, ${(Rows + 1) % 7}, ${(Rows + 1) * 3})").collect()
    val after = sourceVersion("scf_mix")
    inlineRows(tableLog("scf_mix"), before) should be > 100000L
    process(status)
    val inserted = spark
      .range(Rows, Rows + 2)
      .selectExpr("id", "CAST(id % 7 AS INT) AS g", "id * 3 AS v", "'insert' AS change_type")
      .selectExpr("*", s"CAST(CASE WHEN id = $Rows THEN $before ELSE $after END AS BIGINT) AS commit_version")
    assertFeed(
      "scf_mix_out",
      changes("id % 1000 = 7", "delete", small).union(changes("id % 10 = 0", "delete", large)).union(inserted)
    )
  }

  it("streams a view's own table natively past a refresh that grows its file's deletion vector") {
    load("scf_base", deletionVectors = false)
    val feedDefault = "spark.databricks.delta.properties.defaults.enableChangeDataFeed"
    spark.conf.set(feedDefault, "true")
    try spark.sql("CREATE MATERIALIZED VIEW scf_up AS SELECT id, g, v FROM scf_base WHERE v >= 0").collect()
    finally spark.conf.unset(feedDefault)
    val location = MvCatalog.lookup(spark, TableIdentifier("scf_up")).get.location
    val log      = DeltaLog.forTable(spark, new Path(location))
    spark.sql("DELETE FROM scf_base WHERE id % 1000 = 7").collect()
    spark.sql("REFRESH MATERIALIZED VIEW scf_up").collect()
    val small  = log.update().version
    val status = feed("scf_up_out", "scf_up", small)
    process(status)
    spark.sql("DELETE FROM scf_base WHERE id % 20 = 0").collect()
    spark.sql("REFRESH MATERIALIZED VIEW scf_up").collect()
    inlineRows(log, small) should be > 50000L
    process(status)
    // The refresh also rewrites unchanged rows next to the deleted ones, which Delta's rows show as a delete and an
    // insert of the same values.
    val replayed = spark.table("scf_up_out").where(col("commit_version") > small).select("id", "g", "v", "change_type")
    val deleted  = replayed.where("change_type = 'delete'").drop("change_type")
    val inserted = replayed.where("change_type = 'insert'").drop("change_type")
    assertFramesBagEqual(deleted.exceptAll(inserted), rows.where("id % 20 = 0"))
    inserted.exceptAll(deleted).count() shouldBe 0L
  }
}
