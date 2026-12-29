package org.openivm.spark.common

import com.codahale.metrics.Counter
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBRegistry, RocksDBCodec}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.telemetry.metrics.OpenIvmMetrics

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, DataInputStream, DataOutputStream}
import java.nio.charset.StandardCharsets

/** A grouped-window checkpoint holds a source schema of any width, reads one an earlier engine wrote, and treats one it
  * cannot read as a cache miss (#535).
  */
class GroupedWindowCheckpointCdfSpec extends IvmParitySpecBase("grouped-window-checkpoint") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.WindowSinglePassReplaceEnabledKey -> "true",
    FeatureGate.GroupedWindowStateEnabledKey      -> "true"
  )

  private val prefix = "refresh.grouped_window."
  private val remark = "Total measured over the previous 30 days for this account, in reporting currency. " +
    "Excludes reversals and pending transactions. Refreshed at the close of each business day."

  private def ranked(table: String): String =
    s"WITH grouped AS (SELECT k, COUNT(*) AS n, COUNT(DISTINCT v) AS d, SUM(v) AS s FROM $table GROUP BY k) " +
      "SELECT k, n, d, s, RANK() OVER (ORDER BY n DESC) AS rank FROM grouped"

  /** The refresh counters `body` moved, by name. */
  private def counted(body: => Unit): Map[String, Long] = {
    def counts = OpenIvmMetrics.snapshot(prefix).collect { case (name, c: Counter) => name -> c.getCount }
    val before = counts
    body
    counts.map { case (name, count) => name -> (count - before.getOrElse(name, 0L)) }.filter(_._2 != 0L)
  }

  private def stored(view: String): Array[Byte] = GroupedDistinctState.checkpoint(spark, view).get

  private def store(view: String, bytes: Array[Byte]): Unit = {
    val db = OpenIvmRocksDBRegistry.getOrOpen(
      spark,
      OpenIvmStatePaths.perMvDbPath(spark, view),
      OpenIvmStatePaths.PerMvColumnFamilies
    )
    db.withBatch(batch => db.put(batch, "default", RocksDBCodec.utf8("grouped_window:v1:checkpoint"), bytes))
  }

  private def format(bytes: Array[Byte]): Int = new DataInputStream(new ByteArrayInputStream(bytes)).readInt()

  /** `bytes`, a checkpoint in either format, as an earlier engine wrote it: each string with `writeUTF`. */
  private def firstFormat(bytes: Array[Byte]): Array[Byte] = {
    val in      = new DataInputStream(new ByteArrayInputStream(bytes))
    val written = in.readInt()
    def text(): String =
      if (written == 1) in.readUTF()
      else {
        val encoded = new Array[Byte](in.readInt()); in.readFully(encoded); new String(encoded, StandardCharsets.UTF_8)
      }
    val bytesOut = new ByteArrayOutputStream()
    val out      = new DataOutputStream(bytesOut)
    out.writeInt(1)
    out.writeUTF(text()); out.writeUTF(text()); out.writeLong(in.readLong()); out.writeUTF(text())
    val sources = in.readInt()
    out.writeInt(sources)
    (0 until sources).foreach { _ =>
      out.writeUTF(text()); out.writeUTF(text()); out.writeUTF(text())
      out.writeLong(in.readLong()); out.writeUTF(text())
    }
    out.close()
    bytesOut.toByteArray
  }

  it("creates and refreshes from grouped state over a source whose documented schema passes 64 KiB") {
    val metrics = (0 until 255).map(i => f"account_metric_$i%03d BIGINT COMMENT '$remark'")
    sql(s"CREATE TABLE gwc_wide (k BIGINT, v BIGINT, ${metrics.mkString(", ")}) USING DELTA")
    spark.table("gwc_wide").schema.json.getBytes(StandardCharsets.UTF_8).length should be > 65535
    val nulls = Seq.fill(255)("CAST(NULL AS BIGINT)").mkString(", ")
    sql(s"INSERT INTO gwc_wide SELECT id % 4, id % 7, $nulls FROM range(0, 20)")
    sql(s"CREATE MATERIALIZED VIEW gwc_wide_mv AS ${ranked("gwc_wide")}")
    format(stored("gwc_wide_mv")) shouldBe 2
    sql(s"INSERT INTO gwc_wide SELECT id % 6, id % 5, $nulls FROM range(20, 30)")
    counted(sql("REFRESH MATERIALIZED VIEW gwc_wide_mv").collect()).get("selected") shouldBe Some(1L)
    assertMvCorrect("gwc_wide_mv", ranked("gwc_wide"))
  }

  it("refreshes from a checkpoint an earlier engine wrote, and writes the length-prefixed format") {
    sql("CREATE TABLE gwc_old (k BIGINT, v BIGINT) USING DELTA")
    sql("INSERT INTO gwc_old VALUES (1, 7), (1, 7), (2, 8)")
    sql(s"CREATE MATERIALIZED VIEW gwc_old_mv AS ${ranked("gwc_old")}")
    store("gwc_old_mv", firstFormat(stored("gwc_old_mv")))
    format(stored("gwc_old_mv")) shouldBe 1
    sql("INSERT INTO gwc_old VALUES (3, 9), (1, 10)")
    counted(sql("REFRESH MATERIALIZED VIEW gwc_old_mv").collect()).get("selected") shouldBe Some(1L)
    assertMvCorrect("gwc_old_mv", ranked("gwc_old"))
    format(stored("gwc_old_mv")) shouldBe 2
  }

  it("recomputes without grouped state when its checkpoint is cut short") {
    sql("CREATE TABLE gwc_cut (k BIGINT, v BIGINT) USING DELTA")
    sql("INSERT INTO gwc_cut VALUES (1, 7), (2, 8)")
    sql(s"CREATE MATERIALIZED VIEW gwc_cut_mv AS ${ranked("gwc_cut")}")
    store("gwc_cut_mv", firstFormat(stored("gwc_cut_mv")).take(9))
    sql("INSERT INTO gwc_cut VALUES (2, 9)")
    counted(sql("REFRESH MATERIALIZED VIEW gwc_cut_mv").collect()).get("cache_read.rejected.argument") shouldBe
      Some(1L)
    assertMvCorrect("gwc_cut_mv", ranked("gwc_cut"))
  }
}
