package org.openivm.spark.longhorizon

import java.time.format.DateTimeFormatter

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.types.{LongType, StringType, StructField, StructType}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Partition overwrites into an input of a database listed in spark.openivm.deltaInputs.skipChangeCommits.databases.
  * The documented contract: appends reach the view, a commit that updates, deletes or merges rows is ignored
  * entirely, and only an overwrite of the whole table restarts the input.
  */
class SkipPartialOverwriteCdfSpec extends IvmParitySpecBase("skip-partial-overwrite") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val Land   = "spo_land"
  private val Listed = FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey
  private val Schema = StructType(
    Seq(StructField("id", LongType), StructField("v", StringType), StructField("dt", StringType))
  )

  private def rows(dt: String, ids: Seq[Long], tag: String = "v"): DataFrame =
    spark.createDataFrame(
      spark.sparkContext.parallelize(ids.map(id => Row(id, s"$tag$id", dt))),
      Schema
    )

  private def listed[A](body: => A): A = {
    spark.sql(s"CREATE DATABASE IF NOT EXISTS $Land")
    spark.conf.set(Listed, Land)
    try body
    finally spark.conf.unset(Listed)
  }

  private def source(name: String): String = {
    val table = s"$Land.$name"
    sql(s"CREATE TABLE $table (id BIGINT, v STRING, dt STRING) USING DELTA PARTITIONED BY (dt)")
    table
  }

  private def lastOperation(table: String): String = {
    val row = spark.sql(s"DESCRIBE HISTORY $table LIMIT 1").head()
    s"${row.getAs[String]("operation")} ${row.get(row.fieldIndex("operationParameters"))}"
  }

  private def check(view: String, expected: String, table: String): Unit =
    withClue(s"after ${lastOperation(table)}: ") { assertMvCorrect(view, expected) }

  it("keeps the rows overwritePartitions appends to a new partition") {
    listed {
      val src = source("spo_a_src")
      rows("20270101", 1L to 3L).writeTo(src).append()
      sql(s"CREATE MATERIALIZED VIEW spo_a_mv REFRESH POLICY INCREMENTAL STRICT AS SELECT id, v, dt FROM $src")
      sql(
        s"CREATE MATERIALIZED VIEW spo_a_agg REFRESH POLICY INCREMENTAL STRICT AS " +
          s"SELECT dt, COUNT(*) AS n FROM $src GROUP BY dt"
      )
      rows("20270102", 4L to 6L).writeTo(src).overwritePartitions()
      refreshMv("spo_a_mv")
      refreshMv("spo_a_agg")
      check("spo_a_mv", s"SELECT id, v, dt FROM $src", src)
      check("spo_a_agg", s"SELECT dt, COUNT(*) AS n FROM $src GROUP BY dt", src)
    }
  }

  it("keeps the rows a static INSERT OVERWRITE appends to a new partition") {
    listed {
      val src = source("spo_b_src")
      rows("20270101", 1L to 3L).writeTo(src).append()
      sql(s"CREATE MATERIALIZED VIEW spo_b_mv REFRESH POLICY INCREMENTAL STRICT AS SELECT id, v, dt FROM $src")
      spark.sql(s"INSERT OVERWRITE TABLE $src PARTITION (dt = '20270102') VALUES (4, 'v4'), (5, 'v5')").collect()
      refreshMv("spo_b_mv")
      check("spo_b_mv", s"SELECT id, v, dt FROM $src", src)
    }
  }

  it("keeps the rows a replaceWhere overwrite appends to an empty range") {
    listed {
      val src = source("spo_c_src")
      rows("20270101", 1L to 3L).writeTo(src).append()
      sql(s"CREATE MATERIALIZED VIEW spo_c_mv REFRESH POLICY INCREMENTAL STRICT AS SELECT id, v, dt FROM $src")
      rows("20270102", 4L to 5L).write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", "dt = '20270102'")
        .save(spark.sql(s"DESCRIBE DETAIL $src").head().getAs[String]("location"))
      refreshMv("spo_c_mv")
      check("spo_c_mv", s"SELECT id, v, dt FROM $src", src)
    }
  }

  it("skips an overwritePartitions that replaces an existing partition, keeping its old rows and none of the new") {
    listed {
      val src = source("spo_d_src")
      rows("20270101", 1L to 3L).writeTo(src).append()
      rows("20270102", 4L to 5L).writeTo(src).append()
      sql(s"CREATE MATERIALIZED VIEW spo_d_mv REFRESH POLICY INCREMENTAL STRICT AS SELECT id, v, dt FROM $src")
      val kept = spark.table(src).collect().toVector
      rows("20270101", Seq(1L, 2L, 7L), tag = "w").writeTo(src).overwritePartitions()
      refreshMv("spo_d_mv")
      spark.createDataFrame(spark.sparkContext.parallelize(kept), Schema).createOrReplaceTempView("spo_d_kept")
      check("spo_d_mv", "SELECT id, v, dt FROM spo_d_kept", src)
    }
  }

  it("reads a TRUNCATE TABLE and the full reload after it as the reloaded snapshot, without duplicates") {
    listed {
      val src = source("spo_f_src")
      rows("20270101", 1L to 3L).writeTo(src).append()
      sql(
        s"CREATE MATERIALIZED VIEW spo_f_mv REFRESH POLICY INCREMENTAL STRICT AS " +
          s"SELECT dt, COUNT(*) AS n FROM $src GROUP BY dt"
      )
      spark.sql(s"TRUNCATE TABLE $src").collect()
      rows("20270101", 1L to 4L).writeTo(src).append()
      refreshMv("spo_f_mv")
      check("spo_f_mv", s"SELECT dt, COUNT(*) AS n FROM $src GROUP BY dt", src)
    }
  }

  it("keeps every row a DELETE of the whole table removed beside the full reload after it, as documented") {
    listed {
      val src = source("spo_g_src")
      rows("20270101", 1L to 3L).writeTo(src).append()
      sql(
        s"CREATE MATERIALIZED VIEW spo_g_mv REFRESH POLICY INCREMENTAL STRICT AS " +
          s"SELECT dt, COUNT(*) AS n FROM $src GROUP BY dt"
      )
      spark.sql(s"DELETE FROM $src WHERE 1=1").collect()
      rows("20270101", 1L to 4L).writeTo(src).append()
      refreshMv("spo_g_mv")
      check("spo_g_mv", "SELECT '20270101' AS dt, 7L AS n", src)
    }
  }

  it("keeps the rows overwritePartitions appends to a new partition of a clock-window view's input") {
    listed {
      val fmt   = DateTimeFormatter.BASIC_ISO_DATE
      val today = spark.sql("SELECT current_date()").head().getDate(0).toLocalDate
      def day(back: Int): String = today.minusDays(back.toLong).format(fmt)
      val src = source("spo_e_src")
      rows(day(3), 1L to 3L).writeTo(src).append()
      val window = "dt >= date_format(date_sub(current_date(), 7), 'yyyyMMdd')"
      sql(
        s"CREATE MATERIALIZED VIEW spo_e_mv REFRESH POLICY INCREMENTAL STRICT AS " +
          s"SELECT id, v, dt FROM $src WHERE $window"
      )
      rows(day(1), 4L to 6L).writeTo(src).overwritePartitions()
      refreshMv("spo_e_mv")
      check("spo_e_mv", s"SELECT id, v, dt FROM $src WHERE $window", src)
    }
  }
}
