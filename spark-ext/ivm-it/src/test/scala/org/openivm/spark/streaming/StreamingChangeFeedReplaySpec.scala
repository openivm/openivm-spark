package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddCDCFile, AddFile, RemoveFile}
import org.apache.spark.sql.delta.openivm.InlineVectorSize
import org.apache.spark.sql.functions.{col, max}
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, InlineDeletionVectors, MvCatalog}
import org.scalatest.funspec.AnyFunSpec

import scala.concurrent.duration._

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

  /** The bytes of the largest inline deletion vector Delta's change-feed reader writes for `version` of `log`. */
  private def inlineSize(log: DeltaLog, version: Long): Long = {
    val actions = log.getChanges(version, failOnDataLoss = true).take(1).toList.flatMap(_._2)
    val removed = actions.collect {
      case file: RemoveFile if file.deletionVector != null => file.path -> file.deletionVector
    }.toMap
    actions
      .collect {
        case file: AddFile if file.deletionVector != null && removed.contains(file.path) =>
          InlineVectorSize.bytes(log, removed(file.path), file.deletionVector)
      }
      .foldLeft(0L)(math.max)
  }

  /** Streams the ids of `table`, whose payload holds a VARIANT, past a commit whose inline vector Delta's reader passes
    * though the estimate puts it over the default limit.
    */
  private def streamVariantPastNearLimit(table: String, payloadType: String, payload: String): Unit = {
    assume(!org.apache.spark.SPARK_VERSION.startsWith("3."), "Spark 3.5 has no VARIANT type")
    spark
      .sql(
        s"CREATE TABLE $table (id BIGINT, p $payloadType) USING DELTA TBLPROPERTIES (" +
          "'delta.enableDeletionVectors' = 'true', 'delta.enableChangeDataFeed' = 'true')"
      )
      .collect()
    spark
      .range(0L, Rows)
      .selectExpr("id", s"$payload AS p")
      .coalesce(1)
      .write
      .format("delta")
      .mode("append")
      .saveAsTable(table)
    spark.sql(s"DELETE FROM $table WHERE id % 1000 = 7").collect()
    val small = sourceVersion(table)
    val status = createStreamingSql(
      s"""CREATE STREAMING TABLE ${table}_out AS
         |SELECT id, _change_type AS change_type, _commit_version AS commit_version
         |FROM STREAM $table WITH ('readChangeFeed' = 'true', 'startingVersion' = '$small') AS s""".stripMargin
    )
    process(status)
    spark.sql(s"DELETE FROM $table WHERE id % 41 = 0").collect()
    val near = sourceVersion(table)
    process(status)
    val log = tableLog(table)
    InlineDeletionVectors.versions(log, small, near, 62000L) shouldBe Vector(near)
    inlineSize(log, near) should (be > 62000L and be < 65535L)
    def deletes(where: String, version: Long): DataFrame =
      spark
        .range(0L, Rows)
        .where(where)
        .selectExpr("id", "'delete' AS change_type", s"CAST($version AS BIGINT) AS commit_version")
    assertFramesBagEqual(
      spark.table(s"${table}_out").select("id", "change_type", "commit_version"),
      deletes("id % 1000 = 7", small).union(deletes("id % 41 = 0 AND id % 1000 != 7", near))
    )
  }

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

  it("keeps a source column named like the tag a replay gives each file, in any case") {
    Seq("scf_tag" -> "__openivm_change_file", "scf_tag_case" -> "__OpenIVM_Change_File").foreach { case (table, name) =>
      val column = s"`$name`"
      spark
        .sql(
          s"CREATE TABLE $table (id BIGINT, $column STRING) USING DELTA TBLPROPERTIES (" +
            "'delta.enableDeletionVectors' = 'true', 'delta.enableChangeDataFeed' = 'true')"
        )
        .collect()
      spark
        .range(0L, Rows)
        .selectExpr("id", s"CAST(id AS STRING) AS $column")
        .coalesce(1)
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(table)
      spark.sql(s"DELETE FROM $table WHERE id % 1000 = 7").collect()
      val small = sourceVersion(table)
      val status = createStreamingSql(
        s"""CREATE STREAMING TABLE ${table}_out AS
             |SELECT id, $column AS tag, _change_type AS change_type, _commit_version AS commit_version
             |FROM STREAM $table WITH ('readChangeFeed' = 'true', 'startingVersion' = '$small') AS s""".stripMargin
      )
      process(status)
      spark.sql(s"DELETE FROM $table WHERE id % 10 = 0").collect()
      val large = sourceVersion(table)
      inlineRows(tableLog(table), small) should be > 100000L
      process(status)
      def deletes(where: String, version: Long): DataFrame =
        spark
          .range(0L, Rows)
          .where(where)
          .selectExpr(
            "id",
            "CAST(id AS STRING) AS tag",
            "'delete' AS change_type",
            s"CAST($version AS BIGINT) AS commit_version"
          )
      assertFramesBagEqual(
        spark.table(s"${table}_out").select("id", "tag", "change_type", "commit_version"),
        deletes("id % 1000 = 7", small).union(deletes("id % 10 = 0", large))
      )
    }
  }

  it("checks and replays only the files a stream's excludeRegex admits") {
    // First only the excluded file outgrows what Delta passes inline, then the admitted one does too.
    Seq("scf_part" -> 1000L, "scf_both" -> Rows).foreach { case (table, kept) =>
      spark
        .sql(
          s"CREATE TABLE $table (id BIGINT, g INT, v BIGINT, p STRING) USING DELTA PARTITIONED BY (p) " +
            "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true', 'delta.enableChangeDataFeed' = 'true')"
        )
        .collect()
      Seq(("drop", 0L, Rows), ("keep", Rows, Rows + kept)).foreach { case (part, from, until) =>
        spark
          .range(from, until)
          .selectExpr("id", "CAST(id % 7 AS INT) AS g", "id * 3 AS v", s"'$part' AS p")
          .coalesce(1)
          .write
          .format("delta")
          .mode("append")
          .saveAsTable(table)
      }
      spark.sql(s"DELETE FROM $table WHERE id % 1000 = 7").collect()
      val small = sourceVersion(table)
      spark.sql(s"DELETE FROM $table WHERE id % 10 = 0").collect()
      val large = sourceVersion(table)
      inlineRows(tableLog(table), small) should be > 100000L
      process(feed(s"${table}_out", table, large, ", 'excludeRegex' = 'p=drop/'"))
      assertFeed(
        s"${table}_out",
        spark
          .range(Rows, Rows + kept)
          .where("id % 10 = 0")
          .selectExpr(
            "id",
            "CAST(id % 7 AS INT) AS g",
            "id * 3 AS v",
            "'delete' AS change_type",
            s"CAST($large AS BIGINT) AS commit_version"
          )
      )
    }
  }

  it("streams a MAP-column table past an oversized commit where Delta's reader passes it") {
    spark
      .sql(
        "CREATE TABLE scf_map (id BIGINT, m MAP<STRING, BIGINT>) USING DELTA TBLPROPERTIES (" +
          "'delta.enableDeletionVectors' = 'true', 'delta.enableChangeDataFeed' = 'true')"
      )
      .collect()
    spark
      .range(0L, Rows)
      .selectExpr("id", "map('k', id) AS m")
      .coalesce(1)
      .write
      .format("delta")
      .mode("append")
      .saveAsTable("scf_map")
    spark.sql("DELETE FROM scf_map WHERE id % 1000 = 7").collect()
    val small    = sourceVersion("scf_map")
    val listener = new SqlCompletionListener
    spark.streams.addListener(listener)
    try {
      val status = createStreamingSql(
        s"""CREATE STREAMING TABLE scf_map_out AS
           |SELECT id, m['k'] AS k, _change_type AS change_type, _commit_version AS commit_version
           |FROM STREAM scf_map WITH ('readChangeFeed' = 'true', 'startingVersion' = '$small') AS s""".stripMargin
      )
      process(status)
      spark.sql("DELETE FROM scf_map WHERE id % 10 = 0").collect()
      val large = sourceVersion("scf_map")
      inlineRows(tableLog("scf_map"), small) should be > 100000L
      if (io.delta.VERSION == "3.2.0") {
        process(status)
        def deletes(where: String, version: Long): DataFrame =
          spark
            .range(0L, Rows)
            .where(where)
            .selectExpr("id", "id AS k", "'delete' AS change_type", s"CAST($version AS BIGINT) AS commit_version")
        assertFramesBagEqual(
          spark.table("scf_map_out").select("id", "k", "change_type", "commit_version"),
          deletes("id % 1000 = 7", small).union(deletes("id % 10 = 0", large))
        )
      } else {
        // Later Delta can't pass this commit, and a replay can't compare rows that hold a MAP.
        an[Exception] should be thrownBy process(status)
        listener.await(status, 60.seconds).exception.getOrElse("") should include(s"Version $large of")
      }
    } finally spark.streams.removeListener(listener)
  }

  it("streams a MAP-column table whose excludeRegex excludes the only file that outgrows the inline limit") {
    spark
      .sql(
        "CREATE TABLE scf_map_part (id BIGINT, m MAP<STRING, BIGINT>, p STRING) USING DELTA PARTITIONED BY (p) " +
          "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true', 'delta.enableChangeDataFeed' = 'true')"
      )
      .collect()
    Seq(("drop", 0L, Rows), ("keep", Rows, Rows + 1000L)).foreach { case (part, from, until) =>
      spark
        .range(from, until)
        .selectExpr("id", "map('k', id) AS m", s"'$part' AS p")
        .coalesce(1)
        .write
        .format("delta")
        .mode("append")
        .saveAsTable("scf_map_part")
    }
    spark.sql("DELETE FROM scf_map_part WHERE id % 1000 = 7").collect()
    val small = sourceVersion("scf_map_part")
    spark.sql("DELETE FROM scf_map_part WHERE id % 10 = 0").collect()
    val large = sourceVersion("scf_map_part")
    inlineRows(tableLog("scf_map_part"), small) should be > 100000L
    process(
      createStreamingSql(
        s"""CREATE STREAMING TABLE scf_map_part_out AS
           |SELECT id, m['k'] AS k, _change_type AS change_type, _commit_version AS commit_version
           |FROM STREAM scf_map_part WITH ('readChangeFeed' = 'true', 'excludeRegex' = 'p=drop/',
           |  'startingVersion' = '$large') AS s""".stripMargin
      )
    )
    assertFramesBagEqual(
      spark.table("scf_map_part_out").select("id", "k", "change_type", "commit_version"),
      spark
        .range(Rows, Rows + 1000L)
        .where("id % 10 = 0")
        .selectExpr("id", "id AS k", "'delete' AS change_type", s"CAST($large AS BIGINT) AS commit_version")
    )
  }

  it("leaves a commit of a table that doesn't record its change data feed to Delta's reader, which refuses it") {
    spark
      .sql(
        "CREATE TABLE scf_nocdf (id BIGINT, g INT, v BIGINT) USING DELTA TBLPROPERTIES (" +
          "'delta.enableDeletionVectors' = 'true', 'delta.enableChangeDataFeed' = 'false')"
      )
      .collect()
    rows.coalesce(1).write.format("delta").mode("append").saveAsTable("scf_nocdf")
    spark.sql("DELETE FROM scf_nocdf WHERE id % 1000 = 7").collect()
    val small = sourceVersion("scf_nocdf")
    spark.sql("DELETE FROM scf_nocdf WHERE id % 10 = 0").collect()
    val large = sourceVersion("scf_nocdf")
    inlineRows(tableLog("scf_nocdf"), small) should be > 100000L
    val listener = new SqlCompletionListener
    spark.streams.addListener(listener)
    try {
      // The oversized commit is the stream's whole range, so no ordinary commit reaches Delta's reader before it.
      val status = feed("scf_nocdf_out", "scf_nocdf", large)
      an[Exception] should be thrownBy process(status)
      listener.await(status, 60.seconds).exception.getOrElse("") should include("DELTA_MISSING_CHANGE_DATA")
      spark.table("scf_nocdf_out").count() shouldBe 0L
    } finally spark.streams.removeListener(listener)
  }

  it("streams a MAP-column table natively past commits that only the estimate puts over the inline limit") {
    spark
      .sql(
        "CREATE TABLE scf_mapfit (id BIGINT, m MAP<STRING, BIGINT>) USING DELTA TBLPROPERTIES (" +
          "'delta.enableDeletionVectors' = 'true', 'delta.enableChangeDataFeed' = 'true')"
      )
      .collect()
    spark
      .range(0L, Rows)
      .selectExpr("id", "map('k', id) AS m")
      .coalesce(1)
      .write
      .format("delta")
      .mode("append")
      .saveAsTable("scf_mapfit")
    spark.sql("DELETE FROM scf_mapfit WHERE id % 1000 = 7").collect()
    val small = sourceVersion("scf_mapfit")
    val status = createStreamingSql(
      s"""CREATE STREAMING TABLE scf_mapfit_out AS
         |SELECT id, m['k'] AS k, _change_type AS change_type, _commit_version AS commit_version
         |FROM STREAM scf_mapfit WITH ('readChangeFeed' = 'true', 'startingVersion' = '$small') AS s""".stripMargin
    )
    process(status)
    // Rows in all sixteen containers: an inline vector over the default limit but under 65,535 bytes.
    spark.sql("DELETE FROM scf_mapfit WHERE id % 41 = 0").collect()
    val near = sourceVersion("scf_mapfit")
    process(status)
    // Rows packed into two containers, which the estimate puts over 65,535 bytes and which take about 20,500.
    spark.sql("DELETE FROM scf_mapfit WHERE id < 131072 AND id % 2 = 0").collect()
    val dense = sourceVersion("scf_mapfit")
    process(status)
    val log = tableLog("scf_mapfit")
    InlineDeletionVectors.versions(log, small, dense, 62000L) shouldBe Vector(near, dense)
    InlineDeletionVectors.versions(log, near, dense, 65535L) shouldBe Vector(dense)
    inlineSize(log, near) should (be > 62000L and be < 65535L)
    inlineSize(log, dense) should be < 65535L
    def deletes(where: String, version: Long): DataFrame =
      spark
        .range(0L, Rows)
        .where(where)
        .selectExpr("id", "id AS k", "'delete' AS change_type", s"CAST($version AS BIGINT) AS commit_version")
    assertFramesBagEqual(
      spark.table("scf_mapfit_out").select("id", "k", "change_type", "commit_version"),
      deletes("id % 1000 = 7", small)
        .union(deletes("id % 41 = 0 AND id % 1000 != 7", near))
        .union(deletes("id < 131072 AND id % 2 = 0 AND id % 41 != 0", dense))
    )
  }

  it("streams a VARIANT-column table natively past a commit that only the estimate puts over the inline limit") {
    streamVariantPastNearLimit("scf_variant", "VARIANT", "parse_json(CAST(id AS STRING))")
  }

  it("streams a table with a VARIANT nested in a struct natively past such a commit") {
    streamVariantPastNearLimit(
      "scf_variant_nested",
      "STRUCT<j: VARIANT>",
      "named_struct('j', parse_json(CAST(id AS STRING)))"
    )
  }
}
