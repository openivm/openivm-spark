package org.openivm.spark.parity

import org.apache.spark.sql.types.StructType
import org.openivm.spark.commands.{MaterializedViewLifecycle, SourceReadColumns}
import org.openivm.spark.common.MvCatalog
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import java.io.File
import java.security.MessageDigest

/** dbt's import CTEs read a source through `SELECT *` in a CTE or a subquery and keep a few of its columns (#319).
  * Such a view reads only the columns it keeps, so adding, renaming or dropping another one must leave it incremental
  * and exact. A column that reaches its output or a whole-row operator must still refuse, and so must a change to a
  * column it keeps under INCREMENTAL STRICT; AUTO rebuilds the view from that column's new type.
  */
abstract class StarReadColumnDriftScenarios extends IvmParitySpecBase("star-read-column-drift") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.catalog.path"            -> new File(warehouseDir, "catalog").getAbsolutePath,
    "spark.openivm.stateSync.async.enabled" -> "false"
  )

  private val queryHash = "7a3e5c1d9b2f46808192a3b4c5d6e7f8"
  private val mapped =
    "'delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5'"

  private case class View(name: String, body: String, strict: Boolean = false)

  private def source(prefix: String, columnMapping: Boolean = false): String = {
    val name  = s"${prefix}_src"
    val props = if (columnMapping) s" TBLPROPERTIES ($mapped)" else ""
    sql(s"CREATE TABLE $name (id INT, g STRING, v INT, note STRING) USING DELTA$props")
    sql(s"INSERT INTO $name VALUES (1, 'a', 10, 'n1'), (2, 'b', 20, 'n2'), (3, 'a', 30, 'n3')")
    name
  }

  /** Import-CTE and subquery views that keep some of `id`, `g` and `v`, and never `note`. */
  private def imports(prefix: String, src: String): Seq[View] = {
    val aggregate = s"WITH source AS (SELECT * FROM $src), renamed AS (SELECT id, g, v FROM source) " +
      "SELECT g, COUNT(*) AS n, SUM(v) AS s FROM renamed GROUP BY g"
    Seq(
      View(s"${prefix}_imp", aggregate),
      View(s"${prefix}_imp_strict", aggregate, strict = true),
      View(s"${prefix}_sub", s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM (SELECT * FROM $src) q GROUP BY g"),
      View(s"${prefix}_proj", s"WITH source AS (SELECT * FROM $src) SELECT id, g, v FROM source WHERE v > 15", true),
      View(
        s"${prefix}_rn",
        s"WITH source AS (SELECT * FROM $src) " +
          "SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn FROM source"
      )
    )
  }

  private def create(view: View): Unit = {
    val policy = if (view.strict) "REFRESH POLICY INCREMENTAL STRICT " else ""
    sql(
      s"CREATE MATERIALIZED VIEW ${view.name} " +
        s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$queryHash') ${policy}AS ${view.body}"
    ).collect()
  }

  private def refresh(view: View): String =
    sql(s"REFRESH MATERIALIZED VIEW ${view.name} EXPECT QUERY HASH '$queryHash' IF EXISTS")
      .head()
      .getAs[String]("outcome")

  private def incremental(views: Seq[View]): Unit = views.foreach { view =>
    withClue(s"${view.name}: ")(refresh(view) shouldBe "incremental_executed")
    assertMvCorrect(view.name, view.body)
  }

  private def exact(views: Seq[View]): Unit = views.foreach { view =>
    refresh(view)
    assertMvCorrect(view.name, view.body)
  }

  private def failure(view: View): String = {
    val error = intercept[Exception](sql(s"REFRESH MATERIALIZED VIEW ${view.name}").collect())
    Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n")
  }

  private def metadata(view: View) =
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view.name))
      .getOrElse(fail(s"Missing ${view.name}"))

  private def read(view: View): Set[String] =
    SourceReadColumns
      .recorded(metadata(view))
      .map(_.read.values.flatten.toSet)
      .getOrElse(fail(s"${view.name} recorded no read columns"))

  /** Views over a fresh source with one incremental refresh behind them. */
  private def prepared(prefix: String, columnMapping: Boolean = false): (String, Seq[View]) = {
    val src   = source(prefix, columnMapping)
    val views = imports(prefix, src)
    views.foreach(create)
    sql(s"INSERT INTO $src VALUES (4, 'b', 40, 'n4')")
    incremental(views)
    (src, views)
  }

  /** dbt-fabricspark's `table` materialization: a CREATE OR REPLACE from the model's compiled SELECT. */
  private def rebuild(src: String, select: String): Unit = {
    val staged = s"${src}_stg"
    spark.sql(s"CREATE TABLE $staged USING DELTA AS $select")
    spark.sql(
      s"CREATE OR REPLACE TABLE $src USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true') " +
        s"AS SELECT * FROM $staged"
    )
  }

  it("records only the columns import-CTE views keep and maintains them after their source gains a column") {
    val (src, views) = prepared("starcol_add")
    views.foreach(view => withClue(s"${view.name}: ")(read(view) should not contain "note"))
    sql(s"ALTER TABLE $src ADD COLUMNS (c6x INT)")
    sql(s"INSERT INTO $src VALUES (5, 'b', 50, 'n5', 7)")
    incremental(views)
    sql(s"INSERT INTO $src VALUES (6, 'a', 60, 'n6', 8)")
    incremental(views)
  }

  it("maintains import-CTE views after a schema-merging append adds a column") {
    val (src, views) = prepared("starcol_merge")
    spark
      .sql("SELECT 5 AS id, 'b' AS g, 50 AS v, 'n5' AS note, 7 AS c6x")
      .write
      .format("delta")
      .mode("append")
      .option("mergeSchema", "true")
      .saveAsTable(src)
    incremental(views)
    sql(s"INSERT INTO $src VALUES (6, 'a', 60, 'n6', 8)")
    incremental(views)
  }

  it("maintains import-CTE views after a column they do not keep is renamed and columns are commented") {
    val (src, views) = prepared("starcol_rename", columnMapping = true)
    sql(s"ALTER TABLE $src RENAME COLUMN note TO note2")
    sql(s"ALTER TABLE $src ALTER COLUMN note2 COMMENT 'the note'")
    sql(s"ALTER TABLE $src ALTER COLUMN v COMMENT 'the value'")
    sql(s"INSERT INTO $src VALUES (5, 'b', 50, 'n5')")
    incremental(views)
  }

  it("maintains import-CTE views after a column they do not keep is dropped") {
    val (src, views) = prepared("starcol_drop", columnMapping = true)
    sql(s"ALTER TABLE $src DROP COLUMN note")
    sql(s"INSERT INTO $src VALUES (5, 'b', 50)")
    incremental(views)
  }

  it("refuses views whose output or DISTINCT reaches a column their source gained") {
    val src = source("starcol_out")
    val views = Seq(
      View("starcol_out_top", s"SELECT * FROM $src WHERE v > 15"),
      View("starcol_out_cte", s"WITH source AS (SELECT * FROM $src) SELECT * FROM source WHERE v > 15"),
      View(
        "starcol_out_distinct",
        s"WITH source AS (SELECT * FROM $src) SELECT g, COUNT(*) AS n FROM (SELECT DISTINCT * FROM source) d GROUP BY g"
      )
    )
    views.foreach(create)
    sql(s"INSERT INTO $src VALUES (4, 'b', 40, 'n4')")
    exact(views)
    sql(s"ALTER TABLE $src ADD COLUMNS (c6x INT)")
    sql(s"INSERT INTO $src VALUES (5, 'b', 50, 'n5', 7)")
    views.foreach { view =>
      withClue(s"${view.name}: ") {
        val message = failure(view)
        message should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
        message should include("c6x")
      }
    }
  }

  it("rebuilds AUTO import-CTE views and refuses STRICT ones once a column they keep changes type") {
    val src     = source("starcol_type")
    val current = imports("starcol_type", src).take(2)
    val older   = imports("starcol_type_old", src).take(2)
    current.foreach(create)
    SourceReadColumns.withReferencedColumns(spark)(older.foreach(create))
    sql(s"INSERT INTO $src VALUES (4, 'b', 40, 'n4')")
    incremental(current ++ older)
    rebuild(src, s"SELECT id, g, CAST(v AS BIGINT) AS v, note FROM $src")
    // Recorded now or by an older engine, an AUTO view adopts the new type in one rebuild.
    (current ++ older).foreach { view =>
      withClue(s"${view.name}: ") {
        if (view.strict) failure(view) should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
        else {
          refresh(view) shouldBe "full_refresh_executed"
          assertMvCorrect(view.name, view.body)
        }
      }
    }
  }

  it("narrows the read columns an older engine recorded once the columns a view keeps are proven unchanged") {
    val src   = source("starcol_old", columnMapping = true)
    val views = imports("starcol_old", src)
    // Engines before #319 recorded every column a `SELECT *` brings in.
    SourceReadColumns.withReferencedColumns(spark)(views.foreach(create))
    views.foreach(view => withClue(s"${view.name}: ")(read(view) should contain("note")))
    sql(s"INSERT INTO $src VALUES (4, 'b', 40, 'n4')")
    incremental(views)
    sql(s"ALTER TABLE $src ADD COLUMNS (c6x INT)")
    sql(s"INSERT INTO $src VALUES (5, 'b', 50, 'n5', 7)")
    incremental(views)
    sql(s"ALTER TABLE $src RENAME COLUMN note TO note2")
    sql(s"INSERT INTO $src VALUES (6, 'a', 60, 'n6', 8)")
    incremental(views)
    views.foreach(view => withClue(s"${view.name}: ")(read(view) should not contain "note"))
    sql(s"ALTER TABLE $src DROP COLUMN note2")
    sql(s"INSERT INTO $src VALUES (7, 'a', 70, 9)")
    incremental(views)
  }

  it("maintains import-CTE views fingerprinted over every column before read columns were recorded") {
    val (src, views) = prepared("starcol_whole")
    // A CREATE before #297 fingerprinted every column, with comments, and recorded no read columns.
    views.foreach { view =>
      val meta = metadata(view)
      val schemas: Map[String, StructType] =
        meta.sourceTables.map(source => source -> spark.table(source).schema).toMap
      val content = schemas.toSeq.sortBy(_._1).map { case (name, schema) => s"$name=${schema.toDDL}" }
      val digest  = MessageDigest.getInstance("SHA-256").digest(content.mkString("\n").getBytes("UTF-8"))
      MvCatalog.upsert(
        spark,
        meta.copy(
          sourceSchemaFingerprint = digest.map("%02x".format(_)).mkString,
          properties = meta.properties - SourceReadColumns.Property
        )
      )
    }
    sql(s"ALTER TABLE $src ADD COLUMNS (c6x INT)")
    sql(s"INSERT INTO $src VALUES (5, 'b', 50, 'n5', 7)")
    incremental(views)
    views.foreach(view => withClue(s"${view.name}: ")(read(view) should not contain "note"))
  }
}

class StarReadColumnDriftSpec    extends StarReadColumnDriftScenarios with InterceptMode
class StarReadColumnDriftCdfSpec extends StarReadColumnDriftScenarios with CdfMode
