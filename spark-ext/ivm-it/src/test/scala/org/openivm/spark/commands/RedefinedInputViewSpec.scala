package org.openivm.spark.commands

import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A view whose catalog view another owner redefined reports it when no refresh can follow, and says which one. */
class RedefinedInputViewSpec extends IvmParitySpecBase("redefined-input-view") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"         -> "UTC",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  // The tables behind a Delta subscription here have no change data feed.
  private def region(name: String, id: Int, feed: Boolean): Unit = {
    spark.sql(
      s"CREATE TABLE $name(id INT, x INT, day STRING) USING DELTA PARTITIONED BY (day) " +
        s"TBLPROPERTIES ('delta.enableChangeDataFeed'='$feed')"
    )
    spark.sql(
      s"INSERT INTO $name VALUES ($id, 1, DATE_FORMAT(DATE_SUB(CURRENT_DATE(), 90), 'yyyyMMdd')), " +
        s"(${id + 1}, 90, DATE_FORMAT(DATE_SUB(CURRENT_DATE(), 30), 'yyyyMMdd'))"
    )
  }

  private def union(name: String, regions: Seq[Int], filter: String = ""): String =
    regions.map(r => s"SELECT *, 'r$r' AS region FROM ${name}_$r$filter").mkString(" UNION ALL ")

  private def eligibility(mv: String): (String, String) = {
    val row = spark.sql(s"SHOW OPENIVM REFRESH ELIGIBILITY $mv EXPECT QUERY HASH '$hash'").head()
    row.getAs[String]("status") -> row.getAs[String]("reason")
  }

  private def query(name: String, options: String = ""): String =
    s"SELECT id, x + 1 AS x, region, day FROM ${name}_v $options " +
      "WHERE day >= DATE_FORMAT(DATE_SUB(CURRENT_DATE(), 179), 'yyyyMMdd') AND day <= DATE_FORMAT(CURRENT_DATE(), 'yyyyMMdd')"

  /** Creates `<name>_mv` over the regions 1 and 2, refreshes it once, and returns how to create it again. */
  private def created(name: String, feed: Boolean, options: String = ""): () => Unit = {
    (1 to 3).foreach(r => region(s"${name}_$r", r * 10, feed))
    spark.sql(s"CREATE VIEW ${name}_v AS ${union(name, Seq(1, 2))}")
    def create(): Unit = {
      spark.sql(
        s"CREATE MATERIALIZED VIEW ${name}_mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"PARTITIONED BY (day) REFRESH POLICY INCREMENTAL STRICT AS ${query(name, options)}"
      )
      ()
    }
    create()
    spark.sql(s"INSERT INTO ${name}_1 VALUES (13, 5, DATE_FORMAT(CURRENT_DATE(), 'yyyyMMdd'))")
    refreshMv(s"${name}_mv")
    assertMvCorrect(s"${name}_mv", query(name))
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(s"${name}_mv"))
      .get
      .properties
      .contains(DeltaSourcePolicy.Property) shouldBe !feed
    eligibility(s"${name}_mv") shouldBe ("eligible" -> null)
    () => create()
  }

  /** Every refresh refuses and changes nothing, eligibility names the view, and DROP and CREATE follow it. */
  private def reported(name: String, create: () => Unit): Unit = {
    val mv               = s"${name}_mv"
    val version          = mvDataVersion(mv)
    val (status, reason) = eligibility(mv)
    status shouldBe "lifecycle_required"
    reason should (startWith(s"${InputViews.Reason}:") and endWith(s"${name}_v"))
    intercept[Exception](refreshMv(mv)).getMessage should include(s"Redefined catalog view: ${reason.split(":")(1)}.")
    mvDataVersion(mv) shouldBe version
    spark.sql(s"DROP MATERIALIZED VIEW $mv")
    create()
    assertMvCorrect(mv, query(name))
    eligibility(mv) shouldBe ("eligible" -> null)
  }

  private val skipping = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"

  Seq("" -> "input", skipping -> "skipping input").zipWithIndex.foreach { case ((options, kind), i) =>
    Seq[(String, String => String)](
      "a new region over a filled table" -> (union(_, Seq(1, 2, 3))),
      "a retired region"                 -> (union(_, Seq(1))),
      "another filter"                   -> (union(_, Seq(1, 2), " WHERE x < 50"))
    ).zipWithIndex.foreach { case ((change, body), c) =>
      it(s"reports $change behind a subscribed $kind") {
        val name   = s"riv_$i$c"
        val create = created(name, feed = false, options)
        spark.sql(s"ALTER VIEW ${name}_v AS ${body(name)}")
        reported(name, create)
      }
    }
  }

  it("reports a new region to a view of change feeds, which follows any other redefinition by itself") {
    val create = created("riv_f", feed = true)
    spark.sql(s"ALTER VIEW riv_f_v AS ${union("riv_f", Seq(1, 2), " WHERE x < 50")}")
    eligibility("riv_f_mv") shouldBe ("eligible" -> null)
    refreshMv("riv_f_mv")
    assertMvCorrect("riv_f_mv", query("riv_f"))
    spark.sql(s"ALTER VIEW riv_f_v AS ${union("riv_f", Seq(1, 2, 3), " WHERE x < 50")}")
    reported("riv_f", create)
  }
}
