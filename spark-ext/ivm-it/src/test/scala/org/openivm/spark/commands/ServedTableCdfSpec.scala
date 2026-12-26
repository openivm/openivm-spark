package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.LongType
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A view that names a served table in `openivm.servedTable` keeps that plain Delta table equal to its public rows.
  * Each statement that publishes the view writes only the rows whose count changed, in one commit that records the
  * version of the view it holds, and the table keeps its Delta table ID.
  */
class ServedTableCdfSpec extends IvmParitySpecBase("served-table") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                              -> "false",
    FeatureGate.ProfileRefreshKey                                     -> "true",
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed" -> "true",
    // The served table's commits are checked by the rows their history records.
    "spark.databricks.delta.history.metricsEnabled" -> "true"
  )

  private val hash = "5e7a1c3b9d2f4e6a8b0c1d2e3f4a5b6c"

  private def ident(name: String): TableIdentifier = spark.sessionState.sqlParser.parseTableIdentifier(name)

  // A CREATE IF NOT EXISTS, as each run states the view.
  private def cine(view: String, query: String, served: Option[String], key: Option[String] = None): Unit = {
    val properties = Seq(MaterializedViewLifecycle.QueryHashKey -> hash) ++ served.map(ServedTable.Property -> _) ++
      key.map(MvColumnContract.UniqueKeyProperty -> _)
    sql(
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES (" +
        properties.map { case (k, v) => s"'$k' = '$v'" }.mkString(", ") + s") AS $query"
    )
  }

  private def refresh(view: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> row.getAs[String]("reason")
  }

  private def tableId(table: String): String = DeltaTableVersion.requireSnapshot(spark, table).metadata.id

  private def tableVersion(table: String): Long = DeltaTableVersion.requireSnapshot(spark, table).version

  // The version of the view the served table's newest marker records.
  private def marked(served: String): Long =
    DeltaTableVersion
      .requireSnapshot(spark, served)
      .setTransactions
      .filter(_.appId.startsWith("openivm.served."))
      .maxBy(txn => txn.lastUpdated.getOrElse(0L))
      .version >>> 20

  private def published(view: String): Long = MvCatalog.lookup(spark, ident(view)).get.lastVersion

  private def lastCommit(table: String) = sql(s"DESCRIBE HISTORY $table LIMIT 1").head()

  private def metric(table: String, name: String): Long =
    lastCommit(table).getAs[scala.collection.Map[String, String]]("operationMetrics")(name).toLong

  // How the served table's newest write found its rows: from the view's change feed, or by comparing the tables.
  private def servedPath(view: String): String =
    sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .filter(r => r.getAs[String]("view_name").endsWith(view) && r.getAs[String]("step_name") == "served_table")
      .maxBy(_.getAs[java.sql.Timestamp]("profile_timestamp").getTime)
      .getAs[String]("detail")
      .split(' ')
      .collectFirst { case part if part.startsWith("path=") => part.stripPrefix("path=") }
      .getOrElse("")

  /** The served table holds exactly the view's public rows, with its columns, at the version the view published. */
  private def assertServed(view: String, served: String, query: String): Unit = withClue(s"$served for $view: ") {
    val table    = spark.table(served)
    val expected = spark.sql(query)
    table.columns.toSeq shouldBe expected.columns.toSeq
    table.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(table).count() shouldBe 0L
    marked(served) shouldBe published(view)
  }

  it("serves a keyed view in a plain Delta table and writes only the keys that changed") {
    sql("CREATE TABLE sv_k_src (id INT, g STRING, v INT) USING DELTA")
    sql("INSERT INTO sv_k_src VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 30), (4, 'c', 40)")
    val query = "SELECT g, SUM(v) AS s, COUNT(*) AS n FROM sv_k_src GROUP BY g"
    cine("sv_k", query, Some("sv_k_out"), Some("""["g"]"""))
    assertServed("sv_k", "sv_k_out", query)
    spark.sessionState.catalog.getTableMetadata(ident("sv_k_out")).tableType.name should not be "VIEW"
    val id = tableId("sv_k_out")
    sql("INSERT INTO sv_k_src VALUES (5, 'b', 5)")
    sql("UPDATE sv_k_src SET v = v + 1 WHERE id = 1")
    sql("DELETE FROM sv_k_src WHERE g = 'c'")
    refresh("sv_k")._1 shouldBe "incremental_executed"
    assertServed("sv_k", "sv_k_out", query)
    servedPath("sv_k") shouldBe "incremental"
    tableId("sv_k_out") shouldBe id
    lastCommit("sv_k_out").getAs[String]("operation") shouldBe "MERGE"
    (metric("sv_k_out", "numTargetRowsUpdated"), metric("sv_k_out", "numTargetRowsDeleted")) shouldBe ((2L, 1L))
    metric("sv_k_out", "numTargetRowsInserted") shouldBe 0L
    // A refresh with nothing to apply leaves the served table as it is.
    val kept = tableVersion("sv_k_out")
    refresh("sv_k")
    tableVersion("sv_k_out") shouldBe kept
    assertServed("sv_k", "sv_k_out", query)
  }

  it("serves a bag of rows without a key, rewriting only the groups of equal rows whose count changed") {
    sql("CREATE TABLE sv_b_src (id INT, g STRING, v INT) USING DELTA")
    sql("INSERT INTO sv_b_src VALUES (1, 'a', 1), (2, 'a', 1), (3, 'a', 1), (4, 'b', 2), (5, 'c', 3)")
    val query = "SELECT g, v FROM sv_b_src"
    cine("sv_b", query, Some("sv_b_out"))
    assertServed("sv_b", "sv_b_out", query)
    sql("DELETE FROM sv_b_src WHERE id = 2")
    sql("INSERT INTO sv_b_src VALUES (6, 'd', 4)")
    refresh("sv_b")
    assertServed("sv_b", "sv_b_out", query)
    servedPath("sv_b") shouldBe "incremental"
    // The group of three equal 'a' rows is rewritten as two; 'b' and 'c' are not touched.
    (metric("sv_b_out", "numTargetRowsDeleted"), metric("sv_b_out", "numTargetRowsInserted")) shouldBe ((3L, 3L))
    sql("INSERT INTO sv_b_src VALUES (7, 'a', 1), (8, 'b', 2)")
    refresh("sv_b")
    assertServed("sv_b", "sv_b_out", query)
  }

  it("keeps the served table and its ID across REFRESH ... FULL, and writes no rows when none changed") {
    sql("CREATE TABLE sv_f_src (id INT, g STRING, v INT) USING DELTA")
    sql("INSERT INTO sv_f_src VALUES (1, 'a', 10), (2, 'b', 20), (3, 'b', 30)")
    val query = "SELECT g, MAX(v) AS top FROM sv_f_src GROUP BY g"
    cine("sv_f", query, Some("sv_f_out"), Some("""["g"]"""))
    val id = tableId("sv_f_out")
    sql("REFRESH MATERIALIZED VIEW sv_f FULL").collect()
    assertServed("sv_f", "sv_f_out", query)
    tableId("sv_f_out") shouldBe id
    // The rebuild rewrote every row of the view, and the served table took only the new version.
    lastCommit("sv_f_out").getAs[String]("operation") shouldBe "Manual Update"
    sql("INSERT INTO sv_f_src VALUES (4, 'c', 40)")
    sql("REFRESH MATERIALIZED VIEW sv_f FULL").collect()
    assertServed("sv_f", "sv_f_out", query)
    metric("sv_f_out", "numTargetRowsInserted") shouldBe 1L
    tableId("sv_f_out") shouldBe id
  }

  it("overwrites the served table in place, keeping its table ID, when a column of the view changes type") {
    sql("CREATE TABLE sv_r_src (k STRING, v INT) USING DELTA")
    sql("INSERT INTO sv_r_src VALUES ('a', 1), ('a', 2), ('b', 3)")
    val query = "SELECT k, MAX(v) AS v FROM sv_r_src GROUP BY k"
    cine("sv_r", query, Some("sv_r_out"), Some("""["k"]"""))
    val id       = tableId("sv_r_out")
    val location = DeltaTableVersion.requireSnapshot(spark, "sv_r_src").deltaLog.dataPath.toString
    spark
      .table("sv_r_src")
      .select(col("k"), (col("v").cast(LongType) * 10000000000L).as("v"))
      .localCheckpoint()
      .write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
      .save(location)
    refresh("sv_r") shouldBe ("full_refresh_executed" -> "source_schema_changed")
    spark.table("sv_r_out").schema("v").dataType shouldBe LongType
    tableId("sv_r_out") shouldBe id
    assertServed("sv_r", "sv_r_out", query)
    sql("INSERT INTO sv_r_src VALUES ('c', 40000000000)")
    refresh("sv_r")._1 shouldBe "incremental_executed"
    assertServed("sv_r", "sv_r_out", query)
  }

  it("adopts an existing copy by its difference, keeping its table ID, when the next run declares it") {
    sql("CREATE TABLE sv_a_src (id INT, g STRING, v INT) USING DELTA")
    sql("INSERT INTO sv_a_src VALUES (1, 'a', 10), (2, 'b', 20)")
    val query = "SELECT g, SUM(v) AS s FROM sv_a_src GROUP BY g"
    cine("sv_a", query, None)
    // Today's copy, taken before a change it missed.
    spark.sql("CREATE TABLE sv_a_out USING DELTA AS SELECT g, s FROM sv_a").collect()
    sql("INSERT INTO sv_a_src VALUES (3, 'z', 90)")
    refresh("sv_a")
    val id = tableId("sv_a_out")
    cine("sv_a", query, Some("sv_a_out"))
    tableId("sv_a_out") shouldBe id
    assertServed("sv_a", "sv_a_out", query)
    lastCommit("sv_a_out").getAs[String]("operation") shouldBe "MERGE"
    metric("sv_a_out", "numTargetRowsInserted") shouldBe 1L
    sql("UPDATE sv_a_src SET v = 11 WHERE id = 1")
    refresh("sv_a")
    assertServed("sv_a", "sv_a_out", query)
  }

  it("stops serving when the next run no longer declares the table, and leaves the table as it was") {
    sql("CREATE TABLE sv_u_src (id INT, g STRING, v INT) USING DELTA")
    sql("INSERT INTO sv_u_src VALUES (1, 'a', 10), (2, 'b', 20)")
    val query = "SELECT g, SUM(v) AS s FROM sv_u_src GROUP BY g"
    cine("sv_u", query, Some("sv_u_out"))
    assertServed("sv_u", "sv_u_out", query)
    cine("sv_u", query, None)
    MvCatalog.lookup(spark, ident("sv_u")).get.properties.contains(ServedTable.Property) shouldBe false
    val kept = (tableVersion("sv_u_out"), spark.table("sv_u_out").collect().map(_.toString).sorted.toSeq)
    sql("INSERT INTO sv_u_src VALUES (3, 'c', 30)")
    refresh("sv_u")._1 shouldBe "incremental_executed"
    assertMvCorrect("sv_u", query)
    (tableVersion("sv_u_out"), spark.table("sv_u_out").collect().map(_.toString).sorted.toSeq) shouldBe kept
  }
}
