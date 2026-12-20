package org.openivm.spark.commands

import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class StagedLookupCutSpec extends IvmParitySpecBase("staged-lookup-cut") with InterceptMode {
  private val zone                                           = "spark.sql.session.timeZone"
  override protected def extraSparkConf: Map[String, String] = Map(zone -> "UTC")

  Seq(false, true).foreach { bridge =>
    it(s"never publishes part of a later lookup commit to a child (bridge: $bridge)") {
      val items  = s"slc_${bridge}_items"
      val links  = s"slc_${bridge}_links"
      val labels = s"slc_${bridge}_labels"
      val parent = s"slc_${bridge}_parent"
      val child  = s"slc_${bridge}_child"
      val strict = "REFRESH POLICY INCREMENTAL STRICT"
      sql(s"CREATE TABLE $items (id INT) USING DELTA")
      sql(s"CREATE TABLE $labels (id INT, day DATE, label STRING) USING DELTA")
      sql(s"INSERT INTO $items VALUES (1),(2)")
      val lookup = if (bridge) {
        sql(s"CREATE TABLE $links (id INT, stamp TIMESTAMP) USING DELTA")
        sql(s"""INSERT INTO $links VALUES
               |(1,TIMESTAMP '2026-01-03 00:30:00Z'),(2,TIMESTAMP '2026-01-04 12:00:00Z')""".stripMargin)
        s"LEFT JOIN $links a ON f.id=a.id LEFT JOIN $labels d ON CAST(a.stamp AS DATE)=d.day"
      } else s"LEFT JOIN $labels d ON f.id=d.id"
      val body = s"SELECT f.id,d.label FROM $items f $lookup"
      sql(s"CREATE MATERIALIZED VIEW $parent $strict AS $body")
      sql(s"CREATE MATERIALIZED VIEW $child $strict AS SELECT id,label FROM $parent")
      def versions = (mvDataVersion(parent), mvDataVersion(child))
      def retry(): Unit = {
        refreshMv(parent)
        refreshMv(child)
        assertMvCorrect(parent, body)
        assertMvCorrect(child, body)
      }

      val start = versions
      sql(s"INSERT INTO $labels VALUES (1,DATE '2026-01-03','a')")
      val failure = intercept[RuntimeException] {
        CommandConcurrencyInjection.withAfterRefreshCollect {
          sql(s"INSERT INTO $labels VALUES (1,DATE '2026-01-03','b'),(2,DATE '2026-01-04','c')").collect()
        }(refreshMv(parent))
      }
      failure.getMessage should include("Staged lookup cut changed after collection")
      versions shouldBe start
      retry()

      if (bridge) {
        val before = versions
        sql(s"DELETE FROM $labels WHERE id=1")
        MvCommandHelper.withSessionConf(spark, Map(zone -> "America/Los_Angeles")) {
          intercept[RuntimeException](refreshMv(parent)).getMessage should include("Restore the baseline")
        }
        versions shouldBe before
        retry()
      }
    }
  }
}
