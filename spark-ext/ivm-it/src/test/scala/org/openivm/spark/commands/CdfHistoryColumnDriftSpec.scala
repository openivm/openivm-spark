package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Clocked and window views check their sources' Delta history between refreshes. A comment, or a column they do
  * not read being added, renamed or dropped in that history, leaves them incremental; a change to a column they
  * read does not (#297).
  */
class CdfHistoryColumnDriftSpec extends IvmParitySpecBase("cdf-history-column-drift") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "7d3e9f2a1b4c45d6a8e7f9012b3c4d5e"
  private val mapped =
    "'delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5'"
  private val today = "cast(current_date() AS TIMESTAMP)"

  private def clockedBody(source: String): String =
    s"SELECT grp, sum(amount) AS total, count(*) AS cnt FROM $source " +
      "WHERE date_trunc('SECOND', t) >= current_date() - INTERVAL 180 DAYS GROUP BY grp"

  private def windowBody(source: String): String =
    s"SELECT id, grp, amount, sum(amount) OVER (PARTITION BY grp ORDER BY id) AS running FROM $source"

  private def joinedBody(source: String): String =
    s"SELECT s.grp, d.region, sum(s.amount) AS total, count(*) AS cnt FROM $source s " +
      s"JOIN ${source}_dim d ON s.grp = d.grp GROUP BY s.grp, d.region"

  /** A view of `body` over a new source under each of `policies`, the last of them INCREMENTAL STRICT. */
  private def views(prefix: String, body: String => String, policies: Seq[String]): (String, Seq[String]) = {
    val source = s"${prefix}_src"
    sql(
      s"CREATE TABLE $source (id INT, grp STRING, t TIMESTAMP, amount INT, note STRING) USING DELTA TBLPROPERTIES ($mapped)"
    )
    sql(s"INSERT INTO $source VALUES (1, 'a', $today, 10, 'x'), (2, 'b', $today, 20, 'y')")
    val names = policies.map { policy =>
      val view = s"${prefix}_${policy.toLowerCase(java.util.Locale.ROOT).replace(' ', '_')}"
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash') " +
          s"REFRESH POLICY $policy AS ${body(source)}"
      ).collect()
      view
    }
    (source, names)
  }

  private val clockedPolicies = Seq("INCREMENTAL", "INCREMENTAL STRICT")
  private val windowPolicies  = Seq("AUTO", "INCREMENTAL STRICT")

  private def metadata(view: String) =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def refreshed(views: Seq[String], body: String): Unit = views.foreach { view =>
    withClue(s"$view: ") {
      refresh(view) shouldBe "incremental_executed"
      assertMvCorrect(view, body)
    }
  }

  /** Rows land ahead of the added column and the comment, so each falls inside the next refresh's history. A rename
    * or a drop comes first, since Delta's change feed cannot read across one.
    */
  private def survivesUnreadEdits(source: String, views: Seq[String], body: String): Unit = {
    sql(s"INSERT INTO $source VALUES (3, 'a', $today, 5, 'z')")
    sql(s"ALTER TABLE $source ADD COLUMNS (extra INT)")
    sql(s"INSERT INTO $source VALUES (4, 'c', $today, 7, 'w', 1)")
    refreshed(views, body)
    sql(s"ALTER TABLE $source RENAME COLUMN note TO memo")
    sql(s"INSERT INTO $source VALUES (5, 'b', $today, 3, 'v', 2)")
    refreshed(views, body)
    sql(s"ALTER TABLE $source DROP COLUMN extra")
    sql(s"INSERT INTO $source VALUES (6, 'a', $today, 1, 'u')")
    refreshed(views, body)
    sql(s"UPDATE $source SET amount = amount + 1 WHERE id = 1")
    sql(s"ALTER TABLE $source CHANGE COLUMN amount COMMENT 'amount in cents'")
    sql(s"DELETE FROM $source WHERE id = 2")
    refreshed(views, body)
  }

  /** Dropping and adding back a column the views read gives it new values under the same name and type. A view
    * either refuses and keeps its rows or recomputes exactly; an INCREMENTAL STRICT view refuses.
    */
  private def replacedReadColumn(source: String, views: Seq[String], body: String): Unit = {
    val before = views.map(view => view -> spark.table(view).collect().toSet).toMap
    sql(s"ALTER TABLE $source DROP COLUMN amount")
    sql(s"ALTER TABLE $source ADD COLUMNS (amount INT)")
    sql(s"INSERT INTO $source VALUES (3, 'a', $today, 'z', 5)")
    views.foreach { view =>
      withClue(s"$view: ") {
        val refused = scala.util.Try(refresh(view)).isFailure
        if (refused) spark.table(view).collect().toSet shouldBe before(view) else assertMvCorrect(view, body)
        if (view == views.last) refused shouldBe true
      }
    }
  }

  it("keeps clocked views incremental through comment and unread column edits") {
    val (source, names) = views("chd_clocked", clockedBody, clockedPolicies)
    names.foreach(view => metadata(view).properties.keySet should contain(ClockedCdf.Property))
    survivesUnreadEdits(source, names, clockedBody(source))
  }

  it("keeps window views incremental through comment and unread column edits") {
    val (source, names) = views("chd_window", windowBody, windowPolicies)
    names.foreach(view => metadata(view).refreshType shouldBe RefreshTypeCode.WindowPartition)
    survivesUnreadEdits(source, names, windowBody(source))
  }

  it("keeps a STRICT joined group view incremental through comment and unread column edits") {
    sql("CREATE TABLE chd_joined_src_dim (grp STRING, region STRING) USING DELTA")
    sql("INSERT INTO chd_joined_src_dim VALUES ('a', 'east'), ('b', 'west'), ('c', 'east')")
    val (source, names) = views("chd_joined", joinedBody, Seq("INCREMENTAL STRICT"))
    survivesUnreadEdits(source, names, joinedBody(source))
  }

  it("does not maintain clocked views incrementally across a column they read being dropped and added again") {
    val (source, names) = views("chd_clocked_read", clockedBody, clockedPolicies)
    replacedReadColumn(source, names, clockedBody(source))
  }

  it("does not maintain window views incrementally across a column they read being dropped and added again") {
    val (source, names) = views("chd_window_read", windowBody, windowPolicies)
    replacedReadColumn(source, names, windowBody(source))
  }
}
