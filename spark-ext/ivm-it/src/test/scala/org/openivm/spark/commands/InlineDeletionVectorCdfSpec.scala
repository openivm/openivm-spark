package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddFile, RemoveFile}
import org.apache.spark.sql.delta.openivm.InlineVectorSize
import org.apache.spark.sql.functions.col
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, InlineDeletionVectors, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Delta's change-feed reader passes the rows by which a commit changed a file's stored deletion vector inline, in at
  * most 65,535 encoded bytes, and can't read a commit that changes one file's vector by more (delta-io/delta#5662). A
  * refresh replays such a commit from its files and stays incremental and exact.
  */
class InlineDeletionVectorCdfSpec extends IvmParitySpecBase("inline-dv") with CdfMode {

  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false") ++ DeltaLogListings.SparkConf

  private val hash = "6f1d3b5a7c9e0f2a4b6c8d0e1f3a5b7c"

  // Sixteen 65,536-row containers in one file.
  private val Rows = 1L << 20

  private def cine(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view " +
        s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash') AS $query"
    )

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def load(table: String, deletionVectors: Boolean): Unit = {
    sql(
      s"CREATE TABLE $table (id BIGINT, g INT, v BIGINT) USING DELTA " +
        s"TBLPROPERTIES ('delta.enableDeletionVectors' = '$deletionVectors')"
    )
    spark
      .range(0L, Rows)
      .selectExpr("id", "CAST(id % 7 AS INT) AS g", "id * 3 AS v")
      .coalesce(1)
      .write
      .format("delta")
      .mode("append")
      .saveAsTable(table)
  }

  private def tableLog(table: String): DeltaLog = DeltaTableVersion.requireSnapshot(spark, table).deltaLog

  private def viewLog(view: String): DeltaLog =
    DeltaLog.forTable(spark, new Path(MvCatalog.lookup(spark, TableIdentifier(view)).get.location))

  private def version(log: DeltaLog): Long = log.update().version

  /** The most rows a commit of `log` after `since` changed in one file's stored deletion vector, which Delta's reader
    * passes inline.
    */
  private def inlineRows(log: DeltaLog, since: Long): Long =
    log
      .getChanges(since + 1L, failOnDataLoss = true)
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

  private def assertMvCorrect(view: String, expectedSql: String): Unit = withClue(s"$view: ") {
    val expected = spark.sql(expectedSql)
    val actual   = spark.table(view).select(expected.columns.toSeq.map(name => col(s"`$name`")): _*)
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  it("replays a source commit that grows a file's deletion vector past what Delta's change feed passes inline") {
    load("idv_src", deletionVectors = true)
    val query = "SELECT g, COUNT(*) AS n, SUM(v) AS s FROM idv_src GROUP BY g"
    cine("idv_agg", query)
    sql("DELETE FROM idv_src WHERE id % 1000 = 7")
    refresh("idv_agg") shouldBe "incremental_executed"
    val before = version(tableLog("idv_src"))
    sql("DELETE FROM idv_src WHERE id % 10 = 0")
    inlineRows(tableLog("idv_src"), before) should be > 100000L
    refresh("idv_agg") shouldBe "incremental_executed"
    assertMvCorrect("idv_agg", query)
  }

  it("replays a view's commit that grows its file's deletion vector for a view that reads its change feed") {
    load("idv_base", deletionVectors = false)
    val up = "SELECT id, g, v FROM idv_base WHERE v >= 0"
    cine("idv_up", up)
    val down = "SELECT g, COUNT(*) AS n, SUM(v) AS s FROM idv_up GROUP BY g"
    cine("idv_down", down)
    // The view deletes these rows from its one file under its deletion vector, without writing change files.
    sql("DELETE FROM idv_base WHERE id % 1000 = 7")
    refresh("idv_up") shouldBe "incremental_executed"
    refresh("idv_down") shouldBe "incremental_executed"
    val before = version(viewLog("idv_up"))
    sql("DELETE FROM idv_base WHERE id % 20 = 0")
    refresh("idv_up") shouldBe "incremental_executed"
    inlineRows(viewLog("idv_up"), before) should be > 50000L
    refresh("idv_down") shouldBe "incremental_executed"
    assertMvCorrect("idv_up", up)
    assertMvCorrect("idv_down", s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM ($up) GROUP BY g")
  }

  it("checks a range for such commits without listing the log again") {
    sql(
      "CREATE TABLE idv_listed (id BIGINT, g INT, v BIGINT) USING DELTA " +
        "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    )
    sql("INSERT INTO idv_listed VALUES (1, 1, 1), (2, 2, 2), (3, 3, 3)")
    val log   = tableLog("idv_listed")
    val start = version(log)
    // The first DELETE gives the file a vector, passed by path; the second grows it, which a 0-byte limit flags.
    sql("DELETE FROM idv_listed WHERE id = 1")
    sql("DELETE FROM idv_listed WHERE id = 2")
    val end                 = log.update().version
    val (flagged, listings) = DeltaLogListings.counted(InlineDeletionVectors.versions(log, start, end, 0L))
    flagged shouldBe Vector(end)
    listings.getOrElse("idv_listed", 0) shouldBe 0
  }

  it("reads the commits around a replayed one from Delta's change feed in the same refresh") {
    load("idv_mix", deletionVectors = true)
    val query = "SELECT g, COUNT(*) AS n, SUM(v) AS s, MIN(id) AS lo, MAX(id) AS hi FROM idv_mix GROUP BY g"
    cine("idv_mix_agg", query)
    sql("DELETE FROM idv_mix WHERE id % 1000 = 7")
    refresh("idv_mix_agg") shouldBe "incremental_executed"
    val before = version(tableLog("idv_mix"))
    sql(s"INSERT INTO idv_mix VALUES ($Rows, 1, 5), (${Rows + 1L}, 8, 6)")
    sql("DELETE FROM idv_mix WHERE id % 10 = 0")
    sql("UPDATE idv_mix SET v = v + 1 WHERE id % 100000 = 3")
    sql(s"INSERT INTO idv_mix VALUES (${Rows + 2L}, 2, 7)")
    inlineRows(tableLog("idv_mix"), before) should be > 100000L
    refresh("idv_mix_agg") shouldBe "incremental_executed"
    assertMvCorrect("idv_mix_agg", query)
  }

  it("refreshes past an oversized commit of a MAP-column source where Delta's reader passes it") {
    sql(
      "CREATE TABLE idv_map (id BIGINT, g INT, v BIGINT, m MAP<STRING, BIGINT>) USING DELTA " +
        "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    )
    spark
      .range(0L, Rows)
      .selectExpr("id", "CAST(id % 7 AS INT) AS g", "id * 3 AS v", "map('k', id) AS m")
      .coalesce(1)
      .write
      .format("delta")
      .mode("append")
      .saveAsTable("idv_map")
    val query = "SELECT g, COUNT(*) AS n, SUM(v) AS s FROM idv_map GROUP BY g"
    cine("idv_map_agg", query)
    sql("DELETE FROM idv_map WHERE id % 1000 = 7")
    refresh("idv_map_agg") shouldBe "incremental_executed"
    val before = version(tableLog("idv_map"))
    sql("DELETE FROM idv_map WHERE id % 10 = 0")
    inlineRows(tableLog("idv_map"), before) should be > 100000L
    if (io.delta.VERSION == "3.2.0") {
      refresh("idv_map_agg") shouldBe "incremental_executed"
      assertMvCorrect("idv_map_agg", query)
    } else {
      // Later Delta can't pass this commit, and a replay can't compare rows that hold a MAP.
      val error = intercept[Exception](refresh("idv_map_agg"))
      Iterator
        .iterate[Throwable](error)(_.getCause)
        .takeWhile(_ != null)
        .map(cause => Option(cause.getMessage).getOrElse(""))
        .mkString(" ") should include("containing maps")
    }
  }

  it("refreshes past commits of a MAP-column source that only the estimate puts over the inline limit") {
    sql(
      "CREATE TABLE idv_mapfit (id BIGINT, g INT, v BIGINT, m MAP<STRING, BIGINT>) USING DELTA " +
        "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    )
    spark
      .range(0L, Rows)
      .selectExpr("id", "CAST(id % 7 AS INT) AS g", "id * 3 AS v", "map('k', id) AS m")
      .coalesce(1)
      .write
      .format("delta")
      .mode("append")
      .saveAsTable("idv_mapfit")
    val query = "SELECT g, COUNT(*) AS n, SUM(v) AS s FROM idv_mapfit GROUP BY g"
    cine("idv_mapfit_agg", query)
    sql("DELETE FROM idv_mapfit WHERE id % 1000 = 7")
    refresh("idv_mapfit_agg") shouldBe "incremental_executed"
    val log   = tableLog("idv_mapfit")
    val small = version(log)
    // Rows in all sixteen containers: an inline vector over the default limit but under 65,535 bytes.
    sql("DELETE FROM idv_mapfit WHERE id % 41 = 0")
    val near = version(log)
    refresh("idv_mapfit_agg") shouldBe "incremental_executed"
    // Rows packed into two containers, which the estimate puts over 65,535 bytes and which take about 20,500.
    sql("DELETE FROM idv_mapfit WHERE id < 131072 AND id % 2 = 0")
    val dense = version(log)
    refresh("idv_mapfit_agg") shouldBe "incremental_executed"
    InlineDeletionVectors.versions(log, small, dense, 62000L) shouldBe Vector(near, dense)
    InlineDeletionVectors.versions(log, near, dense, 65535L) shouldBe Vector(dense)
    inlineSize(log, near) should (be > 62000L and be < 65535L)
    inlineSize(log, dense) should be < 65535L
    assertMvCorrect("idv_mapfit_agg", query)
  }

  it("refreshes past a RESTORE that swaps a file's deletion vector for one marking other rows") {
    load("idv_restore", deletionVectors = true)
    val log   = tableLog("idv_restore")
    val start = version(log)
    val query = "SELECT g, COUNT(*) AS n, SUM(v) AS s FROM idv_restore GROUP BY g"
    cine("idv_restore_agg", query)
    sql("DELETE FROM idv_restore WHERE id % 16 = 0")
    val deleted = version(log)
    refresh("idv_restore_agg") shouldBe "incremental_executed"
    sql(s"RESTORE TABLE idv_restore TO VERSION AS OF $start")
    refresh("idv_restore_agg") shouldBe "incremental_executed"
    sql("DELETE FROM idv_restore WHERE id % 16 = 1")
    refresh("idv_restore_agg") shouldBe "incremental_executed"
    val other = version(log)
    // The file goes from the rows of id % 16 = 1 marked to those of id % 16 = 0: two disjoint 65,536-row vectors.
    sql(s"RESTORE TABLE idv_restore TO VERSION AS OF $deleted")
    val restored = version(log)
    InlineDeletionVectors.versions(log, other, restored, 62000L) shouldBe Vector(restored)
    inlineSize(log, restored) should be > 65535L
    refresh("idv_restore_agg") shouldBe "incremental_executed"
    assertMvCorrect("idv_restore_agg", query)
  }
}
