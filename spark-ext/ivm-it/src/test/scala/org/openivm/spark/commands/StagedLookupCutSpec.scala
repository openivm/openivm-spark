package org.openivm.spark.commands

import org.openivm.spark.common.{DeltaTableVersion, MvCatalog, StagingCatalog}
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

      sql(s"INSERT INTO $labels VALUES (1,DATE '2026-01-03','a')")
      val cut = DeltaTableVersion.requireLatest(spark, labels)
      CommandConcurrencyInjection.withAfterRefreshCollect {
        sql(s"INSERT INTO $labels VALUES (1,DATE '2026-01-03','b'),(2,DATE '2026-01-04','c')").collect()
      }(refreshMv(parent))
      refreshMv(child)
      val collected = body.replace(s"JOIN $labels d", s"JOIN $labels VERSION AS OF $cut d")
      assertMvCorrect(parent, collected)
      assertMvCorrect(child, collected)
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

  private def rejectBadPayload(parent: String, children: String*): Unit = {
    def id(name: String) = spark.sessionState.sqlParser.parseTableIdentifier(name)
    def progress = (parent +: children).map { name =>
      val meta    = MvCatalog.lookup(spark, id(name)).get
      val pending = StagingCatalog.collectFor(spark, name, meta.sourceTables, meta.sourceWatermarks)
      (mvDataVersion(name), meta.lastVersion, meta.changeWatermarks, pending)
    }
    val before = progress
    intercept[RuntimeException](refreshMv(parent)).getMessage should include("CAST_INVALID_INPUT")
    progress shouldBe before
    MvCommandHelper.hasPinnedOperationGuard(spark, id(parent)) shouldBe false
  }

  it("keeps both old copies and the child intact when a residual lookup payload fails") {
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.ansi.enabled" -> "true")) {
      sql("CREATE TABLE slc_sales (id INT, rev INT) USING DELTA")
      sql("CREATE TABLE slc_prices (id INT, rev INT, tag STRING) USING DELTA")
      sql("INSERT INTO slc_sales VALUES (1,1),(1,1),(2,1)")
      sql("INSERT INTO slc_prices VALUES (2,2,'2.5')")
      val body = """SELECT f.id, CAST(COALESCE(d.tag,'0.0') AS DOUBLE) AS amount
                   |FROM slc_sales f LEFT JOIN slc_prices d ON f.id=d.id AND f.rev<d.rev""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW slc_amounts REFRESH POLICY INCREMENTAL STRICT AS $body")
      sql("CREATE MATERIALIZED VIEW slc_copy REFRESH POLICY INCREMENTAL STRICT AS SELECT id,amount FROM slc_amounts")
      sql("INSERT INTO slc_prices VALUES (1,2,'bad')")
      rejectBadPayload("slc_amounts", "slc_copy")
      val old = "SELECT id, CAST(IF(id=1,0.0,2.5) AS DOUBLE) AS amount FROM slc_sales"
      assertMvCorrect("slc_amounts", old)
      assertMvCorrect("slc_copy", old)

      sql("UPDATE slc_prices SET tag='3.5' WHERE id=1")
      refreshMv("slc_amounts")
      refreshMv("slc_copy")
      assertMvCorrect("slc_amounts", body)
      assertMvCorrect("slc_copy", body)
    }
  }

  Seq(false, true).foreach { pinned =>
    it(s"keeps the unmatched row and permits retry after a joined lookup payload fails (pinned: $pinned)") {
      MvCommandHelper.withSessionConf(spark, Map("spark.sql.ansi.enabled" -> "true")) {
        val buckets = s"slc_${pinned}_buckets"
        val links   = s"slc_${pinned}_entries"
        val tags    = s"slc_${pinned}_tags"
        val view    = s"slc_${pinned}_results"
        sql(s"CREATE TABLE $buckets (code STRING) USING DELTA")
        sql(s"CREATE TABLE $links (item STRING, ref INT) USING DELTA")
        sql(s"CREATE TABLE $tags (ref INT, tag STRING) USING DELTA")
        sql(s"INSERT INTO $buckets VALUES ('next')")
        sql(s"INSERT INTO $tags VALUES (10,'next')")
        val source =
          if (pinned) s"$buckets VERSION AS OF ${DeltaTableVersion.requireLatest(spark, buckets)}" else buckets
        val body = s"""SELECT b.code, CAST(r.item AS INT) AS item FROM $source b LEFT JOIN (
                     |  SELECT l.item,t.tag FROM $links l LEFT JOIN $tags t ON l.ref=t.ref
                     |) r ON b.code <=> r.tag""".stripMargin
        sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body")
        if (pinned) refreshMv(view)
        sql(s"INSERT INTO $links VALUES ('bad',10)")
        rejectBadPayload(view)
        assertMvCorrect(view, "SELECT 'next' AS code, CAST(NULL AS INT) AS item")

        sql(s"UPDATE $links SET item='11' WHERE ref=10")
        refreshMv(view)
        assertMvCorrect(view, body)
      }
    }
  }
}
