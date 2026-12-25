package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog, MvMetadata, PathInputs}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.nio.file.StandardOpenOption
import scala.jdk.CollectionConverters._

/** A definition reads a Delta table by path, as `DELTA.`<path>``, as it reads a catalog table: one input per folder,
  * the same change-feed choice, options and defaults, and the same EXPLAIN and VERIFY reports.
  */
class PathInputCdfSpec extends IvmParitySpecBase("path-input-cdf") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true"
  )

  private val Listed = FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey

  private def at(folder: String): String = new File(s"$warehouseDir/external/$folder").getAbsolutePath

  private def table(path: String, columns: String, properties: String*)(rows: String): Unit = {
    val tblProperties = if (properties.isEmpty) "" else properties.mkString(" TBLPROPERTIES (", ", ", ")")
    spark.sql(s"CREATE TABLE delta.`$path` ($columns) USING DELTA$tblProperties")
    spark.sql(s"INSERT INTO delta.`$path` VALUES $rows")
    ()
  }

  private val Cdf = "'delta.enableChangeDataFeed'='true'"

  private def input(path: String): String = PathInputs.name(DeltaLog.forTable(spark, path).dataPath)

  private def meta(view: String): MvMetadata =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  private def inputs(view: String): Map[String, (String, Boolean)] =
    DeltaInputs.recordedPolicies(meta(view)).map { case (name, policy) => name -> (policy.mode -> policy.skip) }

  private def withConf[A](key: String, value: String)(body: => A): A = {
    spark.conf.set(key, value)
    try body
    finally spark.conf.unset(key)
  }

  private def partnerModel(folder: String, view: String, properties: String*): Unit = {
    val accounts = at(folder)
    table(accounts, "tpid INT, subsidiaryid INT, accountname STRING", properties: _*)(
      "(1, 10, 'contoso'), (2, 20, 'fabrikam'), (NULL, 30, 'orphan')"
    )
    val query =
      s"SELECT tpid, subsidiaryid, UPPER(accountname) AS accountname FROM DELTA.`file:$accounts` WHERE tpid IS NOT NULL"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    meta(view).sourceTables shouldBe Seq(input(accounts))
    inputs(view) shouldBe Map(input(accounts) -> ("log" -> false))
    assertMvCorrect(view, query)

    Seq(
      s"INSERT INTO delta.`$accounts` VALUES (3, 30, 'litware')",
      s"UPDATE delta.`$accounts` SET accountname = 'contoso ltd' WHERE tpid = 1",
      s"MERGE INTO delta.`$accounts` t USING (SELECT 2 AS tpid, 21 AS subsidiaryid, 'fabrikam inc' AS accountname " +
        "UNION ALL SELECT 4, 40, 'adatum') s ON t.tpid = s.tpid WHEN MATCHED THEN UPDATE SET * " +
        "WHEN NOT MATCHED THEN INSERT *",
      s"DELETE FROM delta.`$accounts` WHERE tpid = 3"
    ).foreach { write =>
      spark.sql(write)
      refreshMv(view)
      assertMvCorrect(view, query)
    }
    spark
      .createDataFrame(Seq((5, 50, "wingtip")))
      .toDF("tpid", "subsidiaryid", "accountname")
      .write
      .format("delta")
      .mode("append")
      .save(accounts)
    refreshMv(view)
    assertMvCorrect(view, query)
  }

  it("maintains a partner model over a path without a change data feed through every write") {
    partnerModel("pin_accounts", "pin_accounts_mv")
  }

  it("stays exact when deletion vectors record the path's updates, deletes and merges") {
    partnerModel("pin_dv_accounts", "pin_dv_accounts_mv", "'delta.enableDeletionVectors'='true'")
    val files = DeltaLog.forTable(spark, at("pin_dv_accounts")).update().allFiles.toDF()
    files.where("deletionVector IS NOT NULL").count() should be > 0L
  }

  it("follows a path's daily whole-table overwrite and Fabric V-Order rewrite exactly") {
    val access = at("pin_access")
    table(access, "tpid INT, alias STRING")("(1, 'a')")
    spark.sql(s"INSERT INTO delta.`$access` VALUES (2, 'b')")
    val query = s"SELECT tpid, alias FROM DELTA.`$access` WHERE tpid > 0"
    sql(s"CREATE MATERIALIZED VIEW pin_access_mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    def overwrite(rows: (Int, String)*): Unit =
      spark
        .createDataFrame(rows)
        .toDF("tpid", "alias")
        .write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(access)
    // Fabric's V-Order maintenance rewrites files with dataChange=false under its own operation name.
    def rewrite(): Unit = {
      spark.sql(s"INSERT INTO delta.`$access` VALUES (9, 'z')")
      val snapshot = DeltaLog.forTable(spark, access).update()
      val file     = snapshot.allFiles.collect().head
      val copy     = s"vorder-${java.util.UUID.randomUUID()}.parquet"
      java.nio.file.Files.copy(new File(access, file.path).toPath, new File(access, copy).toPath)
      val now = System.currentTimeMillis()
      val commit = Seq(
        s"""{"commitInfo":{"timestamp":$now,"operation":"OPTIMIZE_VORDER_FAST_REWRITE",""" +
          s""""operationParameters":{"zOrderBy":"[tpid]"},"readVersion":${snapshot.version},"isBlindAppend":false}}""",
        file.removeWithTimestamp(now, dataChange = false).json,
        file.copy(path = copy, modificationTime = now, dataChange = false).json
      )
      val next = new File(f"$access/_delta_log/${snapshot.version + 1}%020d.json").toPath
      java.nio.file.Files.write(next, commit.mkString("", "\n", "\n").getBytes("UTF-8"), StandardOpenOption.CREATE_NEW)
      ()
    }

    overwrite((1, "a2"), (3, "c"))
    refreshMv("pin_access_mv")
    assertMvCorrect("pin_access_mv", query)
    rewrite()
    refreshMv("pin_access_mv")
    assertMvCorrect("pin_access_mv", query)
    overwrite((4, "d"))
    rewrite()
    refreshMv("pin_access_mv")
    assertMvCorrect("pin_access_mv", query)
  }

  it("names every spelling of one folder as one input") {
    val events = at("pin_events")
    table(events, "id INT, v INT", Cdf)("(1, 10), (2, 20)")
    val query =
      s"SELECT a.id, a.v, b.v AS w FROM DELTA.`$events` a JOIN delta.`file:$events/` b ON a.id = b.id"
    sql(s"CREATE MATERIALIZED VIEW pin_spelled_mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    meta("pin_spelled_mv").sourceTables shouldBe Seq(input(events))

    spark.sql(s"UPDATE delta.`$events` SET v = 5 WHERE id = 2")
    spark.sql(s"INSERT INTO delta.`$events` VALUES (3, 30)")
    refreshMv("pin_spelled_mv")
    assertMvCorrect("pin_spelled_mv", query)
  }

  it("reads a path with a change data feed the usual way, joined with a catalog table") {
    val orders = at("pin_orders")
    table(orders, "id INT, region INT, amount INT", Cdf)("(1, 1, 10), (2, 2, 20)")
    sql("CREATE TABLE pin_regions (region INT, label STRING) USING DELTA")
    sql("INSERT INTO pin_regions VALUES (1, 'north'), (2, 'south')")
    val query =
      s"SELECT r.label, SUM(o.amount) AS total FROM DELTA.`$orders` o JOIN pin_regions r ON o.region = r.region " +
        "GROUP BY r.label"
    sql(s"CREATE MATERIALIZED VIEW pin_orders_mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    meta("pin_orders_mv").properties should not contain key(DeltaSourcePolicy.Property)
    meta("pin_orders_mv").sourceTables.toSet shouldBe Set(input(orders), "default.pin_regions")

    spark.sql(s"INSERT INTO delta.`$orders` VALUES (3, 1, 5)")
    spark.sql(s"UPDATE delta.`$orders` SET amount = 25 WHERE id = 2")
    spark.sql("UPDATE pin_regions SET label = 'east' WHERE region = 1")
    refreshMv("pin_orders_mv")
    assertMvCorrect("pin_orders_mv", query)
    spark.sql(s"DELETE FROM delta.`$orders` WHERE id = 1")
    refreshMv("pin_orders_mv")
    assertMvCorrect("pin_orders_mv", query)
  }

  it("honors relation-local options written on a path") {
    val clicks = at("pin_clicks")
    table(clicks, "id INT, page STRING", Cdf)("(1, 'home')")
    sql(
      "CREATE MATERIALIZED VIEW pin_clicks_mv REFRESH POLICY INCREMENTAL STRICT AS SELECT id, page " +
        s"FROM DELTA.`$clicks` WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')"
    )
    inputs("pin_clicks_mv") shouldBe Map(input(clicks) -> ("log" -> true))

    spark.sql(s"UPDATE delta.`$clicks` SET page = 'away' WHERE id = 1")
    spark.sql(s"INSERT INTO delta.`$clicks` VALUES (2, 'cart')")
    refreshMv("pin_clicks_mv")
    assertMvCorrect("pin_clicks_mv", "SELECT * FROM VALUES (1, 'home'), (2, 'cart') AS t(id, page)")
  }

  it("applies the session defaults to a path by its table property and by its folder") {
    spark.sql(s"CREATE DATABASE pin_landing LOCATION '${at("pin_landing")}'")
    val feed   = at("pin_landing/pin_feed")
    val marked = at("pin_marked")
    table(feed, "id INT, v INT", Cdf)("(1, 10)")
    table(marked, "id INT, v INT", "'openivm.skipChangeCommits'='true'")("(1, 10)")
    withConf(Listed, "pin_landing") {
      sql(s"CREATE MATERIALIZED VIEW pin_feed_mv AS SELECT id, v FROM DELTA.`$feed`")
    }
    sql(s"CREATE MATERIALIZED VIEW pin_marked_mv AS SELECT id, v FROM DELTA.`$marked`")
    inputs("pin_feed_mv") shouldBe Map(input(feed) -> ("cdf" -> true))
    inputs("pin_marked_mv") shouldBe Map(input(marked) -> ("log" -> true))

    Seq(feed, marked).foreach { path =>
      spark.sql(s"UPDATE delta.`$path` SET v = 11 WHERE id = 1")
      spark.sql(s"INSERT INTO delta.`$path` VALUES (2, 20)")
    }
    Seq("pin_feed_mv", "pin_marked_mv").foreach { view =>
      refreshMv(view)
      assertMvCorrect(view, "SELECT * FROM VALUES (1, 10), (2, 20) AS t(id, v)")
    }
  }

  it("explains a path input by its name and location") {
    val seed = at("pin_seed")
    table(seed, "k INT, label STRING")("(1, 'a')")
    val explained = new ObjectMapper()
      .readTree(
        sql(s"EXPLAIN CREATE MATERIALIZED VIEW pin_seed_mv AS SELECT k, label FROM DELTA.`$seed`").head().getString(0)
      )
      .get("delta_inputs")
    explained.get("relation_local").asBoolean() shouldBe true
    val entries = explained.get("inputs").elements().asScala.toSeq
    entries.map(entry =>
      (
        entry.get("name").asText(),
        entry.get("location").asText(),
        entry.get("change_feed_mode").asText(),
        entry.get("options").asText()
      )
    ) shouldBe Seq((input(seed), s"file:$seed", "log", "default"))
  }

  it("verifies a view over a path at the versions its refresh read") {
    val ledger = at("pin_ledger")
    table(ledger, "k INT, v BIGINT")("(1, 10), (2, 20)")
    sql(
      "CREATE MATERIALIZED VIEW pin_ledger_mv REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT k, SUM(v) AS total FROM DELTA.`$ledger` GROUP BY k"
    )
    spark.sql(s"INSERT INTO delta.`$ledger` VALUES (1, 5), (3, 30)")
    refreshMv("pin_ledger_mv")
    val verified = sql("VERIFY MATERIALIZED VIEW pin_ledger_mv").head()
    (verified.getAs[String]("status"), verified.getAs[String]("reason")) shouldBe (("PASS", null))
    verified.getAs[scala.collection.Map[String, Any]]("source_versions").keySet shouldBe Set(input(ledger))
  }

  it("resets a path input when a replacement gives its folder a new table ID, then follows its appends") {
    val sales = at("pin_sales")
    table(sales, "tpid INT, alias STRING")("(1, 'a'), (2, 'b')")
    val query = s"SELECT tpid, UPPER(alias) AS alias FROM DELTA.`$sales` WHERE tpid > 0"
    sql(s"CREATE MATERIALIZED VIEW pin_sales_mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    val created = DeltaLog.forTable(spark, sales).update().metadata.id
    spark.sql(
      s"CREATE OR REPLACE TABLE delta.`$sales` USING DELTA AS SELECT * FROM VALUES (3, 'c'), (4, 'd') AS t(tpid, alias)"
    )
    DeltaLog.forTable(spark, sales).update().metadata.id should not be created
    refreshMv("pin_sales_mv")
    assertMvCorrect("pin_sales_mv", query)
    spark.sql(s"INSERT INTO delta.`$sales` VALUES (5, 'e')")
    refreshMv("pin_sales_mv")
    assertMvCorrect("pin_sales_mv", query)
  }
}
