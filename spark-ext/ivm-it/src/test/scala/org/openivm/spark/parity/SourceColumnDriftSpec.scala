package org.openivm.spark.parity

import org.apache.spark.sql.types.StructType
import org.openivm.spark.commands.{MaterializedViewLifecycle, SourceReadColumns}
import org.openivm.spark.common.{ChangeFeedMode, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import java.io.File
import java.security.MessageDigest

/** A view depends only on the source columns it reads (#297). dbt rebuilds an upstream `table` model with
  * `CREATE OR REPLACE TABLE ... AS SELECT`, which can add a column no view reads, and column mapping lets a
  * source rename or drop one. The views over it must keep refreshing. A change to a column they read rebuilds an
  * AUTO view from that column as it is now, and an INCREMENTAL STRICT view refuses it.
  *
  * With `mixedCase` the source declares `Id`, `K`, `V` and `Note`, while the view bodies and writes spell them in
  * lower case, as dbt renders them. The columns a view reads must still match the source's.
  */
abstract class SourceColumnDriftScenarios(mixedCase: Boolean = false)
    extends IvmParitySpecBase(if (mixedCase) "mixed-case-column-drift" else "source-column-drift") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.catalog.path"            -> new File(warehouseDir, "catalog").getAbsolutePath,
    "spark.openivm.stateSync.async.enabled" -> "false"
  )

  private val queryHash = "0f4e8d1c2b3a49586a7b8c9d0e1f2a3b"
  private val mapped =
    "'delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5'"
  private val tag     = if (mixedCase) "mcd" else "scd"
  private val columns = if (mixedCase) Seq("Id", "K", "V", "Note") else Seq("id", "k", "v", "note")

  private case class View(name: String, body: String, strict: Boolean)

  /** An upstream model read by an aggregate and a projection, each under AUTO and INCREMENTAL STRICT. */
  private def model(prefix: String, columnMapping: Boolean = false): (String, Seq[View]) = {
    val source = table(prefix, columnMapping)
    val views = for {
      (shape, body) <- Seq(
        "agg"  -> s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $source GROUP BY k",
        "proj" -> s"SELECT id, k, v FROM $source WHERE v > 0"
      )
      strict <- Seq(false, true)
    } yield View(s"${prefix}_$shape${if (strict) "_strict" else ""}", body, strict)
    views.foreach(view => create(view))
    (source, views)
  }

  private def table(prefix: String, columnMapping: Boolean = false): String = {
    val source = s"${prefix}_src"
    val props  = if (columnMapping) s" TBLPROPERTIES ($mapped)" else ""
    val schema = columns.zip(Seq("INT", "INT", "INT", "STRING")).map { case (name, kind) => s"$name $kind" }
    sql(s"CREATE TABLE $source (${schema.mkString(", ")}) USING DELTA$props")
    sql(s"INSERT INTO $source VALUES (1, 1, 10, 'a'), (2, 1, 11, 'b'), (3, 2, 20, 'c'), (4, 3, 30, 'd')")
    source
  }

  private def create(view: View, replace: Boolean = false): Unit = {
    val policy = if (view.strict) "REFRESH POLICY INCREMENTAL STRICT " else ""
    sql(
      s"CREATE ${if (replace) "OR REPLACE " else ""}MATERIALIZED VIEW ${view.name} " +
        s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$queryHash') ${policy}AS ${view.body}"
    ).collect()
  }

  private def write(source: String, id: Int): Unit = {
    sql(s"INSERT INTO $source (id, k, v) VALUES ($id, 2, ${id * 10})")
    sql(s"UPDATE $source SET v = v + 1 WHERE id = 1")
  }

  private def refresh(view: View): String =
    sql(s"REFRESH MATERIALIZED VIEW ${view.name} EXPECT QUERY HASH '$queryHash' IF EXISTS")
      .head()
      .getAs[String]("outcome")

  /** A guarded REFRESH that must maintain each view incrementally and leave it exact. */
  private def incremental(views: Seq[View], outcomes: Set[String] = Set("incremental_executed")): Unit =
    views.foreach { view =>
      withClue(s"${view.name}: ")(outcomes should contain(refresh(view)))
      assertMvCorrect(view.name, view.body)
    }

  private def failure(view: View): String = {
    val error = intercept[Exception](sql(s"REFRESH MATERIALIZED VIEW ${view.name}").collect())
    Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n")
  }

  private def refused(views: Seq[View]): Unit = views.foreach { view =>
    withClue(s"${view.name}: ")(failure(view) should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE"))
  }

  private def metadata(view: View) =
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view.name))
      .getOrElse(fail(s"Missing ${view.name}"))

  private def sourceSchemas(view: View): Map[String, StructType] =
    metadata(view).sourceTables.map(source => source -> spark.table(source).schema).toMap

  /** dbt-fabricspark's `table` materialization: a CREATE OR REPLACE from the model's compiled SELECT. */
  private def rebuild(source: String, names: Seq[String], rows: String): Unit = {
    val staged = s"${source}_stg"
    spark.sql(s"DROP TABLE IF EXISTS $staged")
    spark.sql(s"CREATE TABLE $staged USING DELTA AS SELECT * FROM VALUES $rows AS s(${names.mkString(", ")})")
    spark.sql(
      s"CREATE OR REPLACE TABLE $source USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true') " +
        s"AS SELECT ${names.mkString(", ")} FROM $staged"
    )
  }

  it("refreshes views exactly after a dbt table rebuild adds a column no view reads") {
    val (source, views) = model(s"${tag}_rebuild")
    write(source, 10)
    incremental(views)
    rebuild(source, columns :+ "extra", "(1, 1, 10, 'a', 7), (3, 2, 25, 'c', 8), (5, 4, 50, 'e', 9)")
    // The rebuild replaces the source in place under a new table ID. In CDF mode every view reads that as the
    // difference of the source's rows (#503); with write interception AUTO recomputes and STRICT refuses that.
    val cdf = changeFeedMode == ChangeFeedMode.Cdf
    views.filterNot(_.strict).foreach { view =>
      withClue(s"${view.name}: ")(Set("full_refresh_executed", "incremental_executed") should contain(refresh(view)))
      assertMvCorrect(view.name, view.body)
    }
    if (cdf) incremental(views.filter(_.strict))
    else
      views.filter(_.strict).foreach { view =>
        withClue(s"${view.name}: ") {
          val message = failure(view)
          message should include("INCREMENTAL STRICT refuses a full refresh")
          message should not include "INCOMPATIBLE_VIEW_SCHEMA_CHANGE"
        }
      }
    write(source, 11)
    incremental(if (cdf) views else views.filterNot(_.strict))
  }

  it("keeps views incremental and exact when a column no view reads is renamed") {
    val (source, views) = model(s"${tag}_rename", columnMapping = true)
    write(source, 10)
    incremental(views)
    sql(s"ALTER TABLE $source RENAME COLUMN ${columns(3)} TO memo")
    write(source, 11)
    incremental(views)
  }

  it("keeps views incremental and exact when a column no view reads is added, dropped and added again") {
    val (source, views) = model(s"${tag}_added", columnMapping = true)
    sql(s"ALTER TABLE $source ADD COLUMNS (extra INT)")
    sql(s"INSERT INTO $source (id, k, v, note, extra) VALUES (10, 2, 100, 'x', 1)")
    incremental(views)
    sql(s"ALTER TABLE $source DROP COLUMN extra")
    write(source, 11)
    incremental(views)
    // The same name now has a new physical column.
    sql(s"ALTER TABLE $source ADD COLUMNS (extra INT)")
    write(source, 12)
    incremental(views)
  }

  it("rebuilds AUTO views and refuses STRICT ones once a column they read changes type") {
    val (source, views) = model(s"${tag}_widened")
    write(source, 10)
    incremental(views)
    rebuild(source, columns, "(1, 1, CAST(10 AS BIGINT), 'a'), (3, 2, CAST(25 AS BIGINT), 'c')")
    refused(views.filter(_.strict))
    // AUTO adopts the column's new type in one rebuild, as REFRESH ... FULL would.
    views.filterNot(_.strict).foreach { view =>
      val receipt = sql(s"REFRESH MATERIALIZED VIEW ${view.name} EXPECT QUERY HASH '$queryHash' IF EXISTS").head()
      withClue(s"${view.name}: ") {
        receipt.getAs[String]("outcome") shouldBe "full_refresh_executed"
        receipt.getAs[String]("reason") shouldBe "source_schema_changed"
      }
      assertMvCorrect(view.name, view.body)
    }
    write(source, 11)
    incremental(views.filterNot(_.strict))
  }

  it("refuses a rename or a drop of a column the views read") {
    // The query no longer resolves; a change-feed refresh can analyze it before it compares fingerprints.
    def unreadable(views: Seq[View]): Unit = views.foreach { view =>
      withClue(s"${view.name}: ") {
        failure(view) should (include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE") or include("UNRESOLVED_COLUMN"))
      }
    }
    val (renamed, views) = model(s"${tag}_read_rename", columnMapping = true)
    sql(s"ALTER TABLE $renamed RENAME COLUMN ${columns(2)} TO amount")
    sql(s"INSERT INTO $renamed (id, k, amount) VALUES (10, 2, 100)")
    unreadable(views)

    val (dropped, others) = model(s"${tag}_read_drop", columnMapping = true)
    sql(s"ALTER TABLE $dropped DROP COLUMN ${columns(2)}")
    sql(s"INSERT INTO $dropped (id, k) VALUES (10, 2)")
    unreadable(others)
  }

  it("recomputes AUTO views and refuses STRICT ones when a column they read is dropped and added again") {
    val (source, views) = model(s"${tag}_read_readd", columnMapping = true)
    write(source, 10)
    incremental(views)
    sql(s"ALTER TABLE $source DROP COLUMN ${columns(2)}")
    sql(s"ALTER TABLE $source ADD COLUMNS (${columns(2)} INT)")
    write(source, 11)
    // Every earlier row now reads NULL for the column, and no change row records that.
    views.filterNot(_.strict).foreach { view =>
      withClue(s"${view.name}: ")(refresh(view) shouldBe "full_refresh_executed")
      assertMvCorrect(view.name, view.body)
    }
    views.filter(_.strict).foreach { view =>
      withClue(s"${view.name}: ")(failure(view) should include("INCREMENTAL STRICT refuses a full refresh"))
    }
    write(source, 12)
    incremental(views.filterNot(_.strict))
  }

  it("keeps the columns of a SELECT * view and refuses to refresh it once its source gains a column") {
    val source = table(s"${tag}_star")
    val views = Seq(false, true).map { strict =>
      View(s"${tag}_star_all${if (strict) "_strict" else ""}", s"SELECT * FROM $source", strict)
    }
    views.foreach(view => create(view))
    write(source, 10)
    incremental(views)
    sql(s"ALTER TABLE $source ADD COLUMNS (extra INT)")
    write(source, 11)
    views.foreach { view =>
      withClue(s"${view.name}: ") {
        val message = failure(view)
        message should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
        message should include("extra")
        spark.table(view.name).columns.toSeq shouldBe columns
      }
    }
    // The same SQL, created again, reads the new column.
    views.foreach { view =>
      create(view, replace = true)
      spark.table(view.name).columns.toSeq shouldBe columns :+ "extra"
      assertMvCorrect(view.name, view.body)
    }
  }

  it("accepts a fingerprint recorded over every column after a column no view reads was added") {
    val (source, views) = model(s"${tag}_legacy")
    // A CREATE before #297 recorded every column, with comments, and no read columns.
    views.foreach { view =>
      val meta    = metadata(view)
      val content = sourceSchemas(view).toSeq.sortBy(_._1).map { case (name, schema) => s"$name=${schema.toDDL}" }
      val digest  = MessageDigest.getInstance("SHA-256").digest(content.mkString("\n").getBytes("UTF-8"))
      MvCatalog.upsert(
        spark,
        meta.copy(
          sourceSchemaFingerprint = digest.map("%02x".format(_)).mkString,
          properties = meta.properties - SourceReadColumns.Property
        )
      )
    }
    sql(s"ALTER TABLE $source ADD COLUMNS (extra INT)")
    write(source, 10)
    incremental(views)
    views.foreach { view =>
      withClue(s"${view.name}: ") {
        val meta = metadata(view)
        val read = SourceReadColumns.recorded(meta).map(_.read).getOrElse(fail("read columns were not recorded"))
        meta.sourceSchemaFingerprint shouldBe MvCatalog.schemaFingerprint(sourceSchemas(view), Map.empty, read)
      }
    }
    write(source, 11)
    incremental(views)
  }
}

class SourceColumnDriftSpec             extends SourceColumnDriftScenarios with InterceptMode
class SourceColumnDriftCdfSpec          extends SourceColumnDriftScenarios with CdfMode
class MixedCaseSourceColumnDriftSpec    extends SourceColumnDriftScenarios(mixedCase = true) with InterceptMode
class MixedCaseSourceColumnDriftCdfSpec extends SourceColumnDriftScenarios(mixedCase = true) with CdfMode
