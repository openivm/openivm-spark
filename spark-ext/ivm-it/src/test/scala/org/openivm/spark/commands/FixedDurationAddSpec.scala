package org.openivm.spark.commands

import org.openivm.spark.common.RefreshProfileCatalog
import org.openivm.spark.optimizer.FixedDurationAdd
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class FixedDurationAddSpec extends IvmParitySpecBase("fixed-duration") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map("spark.openivm.profile.refresh" -> "true", "spark.sql.session.timeZone" -> "UTC")

  it("uses the same bounded expression for a pinned CREATE and after a source append") {
    sql("CREATE TABLE elapsed (id INT, t TIMESTAMP, shift INT, horizon TIMESTAMP) USING DELTA")
    sql("INSERT INTO elapsed VALUES (1, TIMESTAMP '2024-02-29 22:00:00', 4, TIMESTAMP '2024-03-01 01:00:00')")
    val text = """WITH obs AS (
      | SELECT id, CASE WHEN timestampadd(HOUR, greatest(shift, 2), t) > horizon THEN 1 ELSE 0 END AS late
      | FROM elapsed)
      |SELECT * FROM obs UNION ALL SELECT id, 0 AS late FROM elapsed WHERE id > 1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW timed_edges REFRESH POLICY FULL AS $text")
    assertMvCorrect("timed_edges", text)
    sql("INSERT INTO elapsed VALUES (2, TIMESTAMP '1970-01-01 00:00:00', NULL, TIMESTAMP '1970-01-01 02:00:00')")
    refreshMv("timed_edges")
    assertMvCorrect("timed_edges", text)
    val steps = RefreshProfileCatalog.scanAll(spark).map(_.stepName)
    assert(steps.contains("create_fixed_duration"))
    assert(steps.contains("full_refresh_fixed_duration"))
  }

  private def inZone(zone: String)(body: => Unit): Unit = {
    val name    = "spark.sql.session.timeZone"
    val initial = spark.conf.get(name)
    try { spark.conf.set(name, zone); body }
    finally spark.conf.set(name, initial)
  }

  private val source = """
    SELECT k, timestamp_micros(v) AS t, q, fallback FROM VALUES
      (0, 0L, 0, NULL), (1, -1L, -1, NULL), (2, 1L, 3, 5),
      (3, NULL, 1, 2), (4, 123456L, NULL, NULL), (5, 0L, -2147483648, NULL),
      (6, -1000L, 2147483647, NULL), (7, 9223372036854775807L, -1, NULL),
      (8, -9223372036854775807L, 1, NULL), (9, -1L, NULL, 2)
    AS s(k,v,q,fallback)
  """

  it("preserves microseconds, NULLs, duplicates and extreme keys under UNION ALL") {
    for (zone <- Seq("UTC", "+05:30")) inZone(zone) {
      val arm    = "SELECT k, unix_micros(timestampadd(HOUR, greatest(q, fallback), t)) u FROM input"
      val before = spark.sql(s"WITH input AS ($source) $arm UNION ALL $arm")
      val after  = FixedDurationAdd(before)
      assert(before ne after)
      assert(after.schema == before.schema)
      assert(after.collect().toSeq.sortBy(_.getInt(0)) == before.collect().toSeq.sortBy(_.getInt(0)))
    }
  }

  it("keeps literal anchors exact on fixed offsets and delegates calendar shifts to Spark") {
    for (zone <- Seq("UTC", "+05:30", "America/New_York")) inZone(zone) {
      val before = spark.sql(
        s"SELECT k, unix_micros(timestampadd(HOUR, q, TIMESTAMP '2026-03-08 01:00:00.123456')) u FROM ($source)"
      )
      val after = FixedDurationAdd(before)
      assert((before eq after) == (zone == "America/New_York"))
      assert(after.schema == before.schema)
      assert(after.collect().toSeq.sortBy(_.getInt(0)) == before.collect().toSeq.sortBy(_.getInt(0)))
    }
  }

  it("preserves timestamp overflow and does not specialize calendar or local-time expressions") {
    inZone("UTC") {
      val t     = spark.sql(s"SELECT timestampadd(HOUR, 1, t) FROM ($source) WHERE k = 7")
      val safer = FixedDurationAdd(t)
      assert(safer ne t)
      val e1 = intercept[Exception](t.collect())
      val e2 = intercept[Exception](safer.collect())
      assert(e1.getClass == e2.getClass)
      for (expr <- Seq("timestampadd(DAY, q, t)", "timestampadd(HOUR,q,CAST(t AS TIMESTAMP_NTZ))")) {
        val df = spark.sql(s"SELECT $expr FROM ($source)")
        assert(FixedDurationAdd(df) eq df)
      }
    }
    inZone("America/New_York") {
      val df = spark.sql(s"SELECT timestampadd(HOUR, q, t) FROM ($source)")
      assert(FixedDurationAdd(df) eq df)
    }
  }
}
