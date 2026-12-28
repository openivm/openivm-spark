package org.openivm.spark.streaming

import org.apache.spark.sql.DataFrame
import org.openivm.spark.common.{DeltaTableVersion, InlineDeletionVectors}
import org.scalatest.funspec.AnyFunSpec

/** A streaming table that reads a Delta change data feed natively streams past a `RESTORE` that swaps a file's
  * deletion vector for one that marks other rows, which Delta's reader passes as two inline vectors (#552).
  */
class StreamingChangeFeedRestoreSpec extends AnyFunSpec with StreamingSqlTestSupport {

  // Sixteen 65,536-row containers in one file.
  private val Rows = 1L << 20

  private def rows: DataFrame = spark.range(0L, Rows).selectExpr("id", "CAST(id % 7 AS INT) AS g", "id * 3 AS v")

  private def changes(where: String, kind: String, version: Long): DataFrame =
    rows.where(where).selectExpr("*", s"'$kind' AS change_type", s"CAST($version AS BIGINT) AS commit_version")

  it("streams a RESTORE that swaps a file's deletion vector for one marking other rows") {
    spark
      .sql(
        "CREATE TABLE scr_src (id BIGINT, g INT, v BIGINT) USING DELTA TBLPROPERTIES (" +
          "'delta.enableDeletionVectors' = 'true', 'delta.enableChangeDataFeed' = 'true')"
      )
      .collect()
    rows.coalesce(1).write.format("delta").mode("append").saveAsTable("scr_src")
    val start = sourceVersion("scr_src")
    spark.sql("DELETE FROM scr_src WHERE id % 16 = 0").collect()
    val deleted = sourceVersion("scr_src")
    val status = createStreamingSql(
      s"""CREATE STREAMING TABLE scr_out AS
         |SELECT id, g, v, _change_type AS change_type, _commit_version AS commit_version
         |FROM STREAM scr_src WITH ('readChangeFeed' = 'true', 'startingVersion' = '$deleted') AS s""".stripMargin
    )
    process(status)
    spark.sql(s"RESTORE TABLE scr_src TO VERSION AS OF $start").collect()
    val undeleted = sourceVersion("scr_src")
    process(status)
    spark.sql("DELETE FROM scr_src WHERE id % 16 = 1").collect()
    val other = sourceVersion("scr_src")
    process(status)
    // The file goes from the rows of id % 16 = 1 marked to those of id % 16 = 0: two disjoint 65,536-row vectors.
    spark.sql(s"RESTORE TABLE scr_src TO VERSION AS OF $deleted").collect()
    val restored = sourceVersion("scr_src")
    val log      = DeltaTableVersion.requireSnapshot(spark, "scr_src").deltaLog
    InlineDeletionVectors.versions(log, other, restored, 62000L) shouldBe Vector(restored)
    process(status)
    assertFramesBagEqual(
      spark.table("scr_out").select("id", "g", "v", "change_type", "commit_version"),
      changes("id % 16 = 0", "delete", deleted)
        .union(changes("id % 16 = 0", "insert", undeleted))
        .union(changes("id % 16 = 1", "delete", other))
        .union(changes("id % 16 = 0", "delete", restored))
        .union(changes("id % 16 = 1", "insert", restored))
    )
  }
}
