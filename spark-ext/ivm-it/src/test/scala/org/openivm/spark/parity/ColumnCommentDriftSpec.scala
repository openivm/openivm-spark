package org.openivm.spark.parity

import org.apache.spark.sql.types.StructType
import org.openivm.spark.commands.{MaterializedViewLifecycle, SourceReadColumns}
import org.openivm.spark.common.MvCatalog
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import java.io.File
import java.security.MessageDigest

/** Column comments are documentation, not source schema (#297). dbt-fabricspark's persist_docs rewrites them after
  * every build with `ALTER TABLE ... CHANGE COLUMN ... COMMENT`, and the views over the model must keep refreshing.
  */
abstract class ColumnCommentDriftScenarios extends IvmParitySpecBase("column-comment-drift") {
  self: IvmParityMode =>

  protected def catalogBackend: String = "rocksdb"

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.catalog.backend"         -> catalogBackend,
    "spark.openivm.catalog.path"            -> new File(warehouseDir, "catalog").getAbsolutePath,
    "spark.openivm.stateSync.async.enabled" -> "false"
  )

  private val queryHash = "6f1c2d3e4a5b46978a9b0c1d2e3f4a5b"

  private case class View(name: String, body: String, strict: Boolean)

  /** dbt-fabricspark's persist_docs DDL for each documented column. */
  private def document(table: String, comments: (String, String)*): Unit =
    comments.foreach { case (column, text) => sql(s"ALTER TABLE $table CHANGE COLUMN $column COMMENT '$text'") }

  /** An upstream model read by an aggregate and a projection, each under AUTO and INCREMENTAL STRICT. */
  private def model(prefix: String, documented: Boolean, value: String = "v INT"): (String, Seq[View]) = {
    val source = s"${prefix}_src"
    sql(s"CREATE TABLE $source (id INT, k INT, $value, note STRING) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 1, 10, 'a'), (2, 1, 11, 'b'), (3, 2, 20, 'c'), (4, 3, 30, 'd')")
    if (documented) document(source, "k" -> "grouping key", "v" -> "amount")
    val views = for {
      (shape, body) <- Seq(
        "agg"  -> s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $source GROUP BY k",
        "proj" -> s"SELECT id, k, v FROM $source WHERE v > 0"
      )
      strict <- Seq(false, true)
    } yield View(s"${prefix}_$shape${if (strict) "_strict" else ""}", body, strict)
    views.foreach { view =>
      val policy = if (view.strict) "REFRESH POLICY INCREMENTAL STRICT " else ""
      sql(
        s"CREATE MATERIALIZED VIEW ${view.name} " +
          s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$queryHash') ${policy}AS ${view.body}"
      ).collect()
    }
    (source, views)
  }

  private def write(source: String, id: Int): Unit = {
    sql(s"INSERT INTO $source (id, k, v, note) VALUES ($id, 2, ${id * 10}, 'n')")
    sql(s"UPDATE $source SET v = v + 1 WHERE id = 1")
  }

  /** A guarded REFRESH that must maintain each view incrementally and leave it exact. */
  private def refresh(views: Seq[View], outcomes: Set[String] = Set("incremental_executed")): Unit =
    views.foreach { view =>
      val receipt = sql(s"REFRESH MATERIALIZED VIEW ${view.name} EXPECT QUERY HASH '$queryHash' IF EXISTS").head()
      withClue(s"${view.name}: ")(outcomes should contain(receipt.getAs[String]("outcome")))
      assertMvCorrect(view.name, view.body)
    }

  private def refused(views: Seq[View]): Unit = views.foreach { view =>
    val error    = intercept[Exception](sql(s"REFRESH MATERIALIZED VIEW ${view.name}").collect())
    val messages = Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).map(_.getMessage)
    withClue(s"${view.name}: ")(messages.mkString("\n") should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE"))
  }

  private def metadata(view: View) =
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view.name))
      .getOrElse(fail(s"Missing ${view.name}"))

  private def sourceSchemas(view: View): Map[String, StructType] =
    metadata(view).sourceTables.map(source => source -> spark.table(source).schema).toMap

  /** A fingerprint as a CREATE recorded it before #297: SHA-256 over sorted `name=DDL` lines of every column. */
  private def recordWithComments(views: Seq[View]): Unit = views.foreach { view =>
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

  private def rerecorded(views: Seq[View]): Unit = views.foreach { view =>
    withClue(s"${view.name}: ") {
      val meta = metadata(view)
      val read = SourceReadColumns.recorded(meta).map(_.read).getOrElse(fail("read columns were not recorded"))
      meta.sourceSchemaFingerprint shouldBe MvCatalog.schemaFingerprint(sourceSchemas(view), Map.empty, read)
    }
  }

  it("keeps AUTO and STRICT views incremental and exact when persist_docs edits a description") {
    val (source, views) = model("ccd_edit", documented = true)
    write(source, 10)
    refresh(views)
    document(source, "v" -> "amount in cents")
    refresh(views, Set("incremental_executed", "no_pending_deltas", "noop_fast_exit", "cdf_net_zero_skip"))
    write(source, 11)
    refresh(views)
    // The next dbt run re-applies every description.
    document(source, "k" -> "grouping key", "v" -> "amount in cents")
    write(source, 12)
    refresh(views)
  }

  it("keeps views incremental when persist_docs writes the first descriptions of a model") {
    val (source, views) = model("ccd_first", documented = false)
    write(source, 10)
    refresh(views)
    document(source, "k" -> "grouping key", "v" -> "amount")
    write(source, 11)
    refresh(views)
  }

  it("keeps views incremental when a column no view reads is described") {
    val (source, views) = model("ccd_unread", documented = true)
    document(source, "note" -> "free text")
    write(source, 10)
    refresh(views)
  }

  it("re-records a fingerprint taken with comments on the next refresh") {
    val (source, views) = model("ccd_legacy", documented = true)
    recordWithComments(views)
    write(source, 10)
    refresh(views)
    rerecorded(views)
    document(source, "v" -> "amount in cents")
    write(source, 11)
    refresh(views)
  }

  it("accepts a fingerprint taken with comments that changed before the next refresh") {
    val (source, views) = model("ccd_wedged", documented = true)
    recordWithComments(views)
    document(source, "v" -> "amount in cents", "note" -> "free text")
    write(source, 10)
    refresh(views)
    rerecorded(views)
  }

  it("rebuilds AUTO views on a change to a column they read, and refuses STRICT and legacy-fingerprinted ones") {
    val (source, views) = model("ccd_nullable", documented = true, value = "v INT NOT NULL")
    document(source, "v" -> "amount in cents")
    write(source, 10)
    refresh(views)
    sql(s"ALTER TABLE $source ALTER COLUMN v DROP NOT NULL")
    write(source, 11)
    refused(views.filter(_.strict))
    refresh(views.filterNot(_.strict), Set("full_refresh_executed"))

    val (legacySource, legacy) = model("ccd_legacy_nullable", documented = true, value = "v INT NOT NULL")
    recordWithComments(legacy)
    document(legacySource, "v" -> "amount in cents")
    sql(s"ALTER TABLE $legacySource ALTER COLUMN v DROP NOT NULL")
    write(legacySource, 10)
    refused(legacy)
  }
}

class ColumnCommentDriftSpec    extends ColumnCommentDriftScenarios with InterceptMode
class ColumnCommentDriftCdfSpec extends ColumnCommentDriftScenarios with CdfMode

class ColumnCommentDriftDeltaCatalogCdfSpec extends ColumnCommentDriftScenarios with CdfMode {
  override protected def catalogBackend: String = "delta"
}
