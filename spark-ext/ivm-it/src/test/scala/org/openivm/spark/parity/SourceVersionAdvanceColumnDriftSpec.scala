package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** ADVANCE SOURCE VERSIONS compares only the columns a pinned view reads, without comments (#297). */
class SourceVersionAdvanceColumnDriftSpec extends IvmParitySpecBase("source-version-column-drift") with CdfMode {

  private val mapped =
    "'delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5'"

  private def latestVersion(table: String): Long =
    spark.sql(s"DESCRIBE HISTORY $table").selectExpr("max(version)").head().getLong(0)

  private def body(source: String, version: Long): String =
    s"SELECT grp, SUM(amount) AS total, COUNT(*) AS cnt FROM $source VERSION AS OF $version GROUP BY grp"

  /** A view pinned to the current version of a new source; returns that version. */
  private def pinned(source: String, view: String): Long = {
    sql(s"CREATE TABLE $source (id INT, grp STRING, amount INT, note STRING) USING DELTA TBLPROPERTIES ($mapped)")
    sql(s"INSERT INTO $source VALUES (1, 'a', 10, 'x'), (2, 'b', 20, 'y')")
    val version = latestVersion(source)
    sql(s"CREATE MATERIALIZED VIEW $view AS ${body(source, version)}")
    version
  }

  private def advance(view: String, source: String): Long = {
    val target = latestVersion(source)
    sql(s"ALTER MATERIALIZED VIEW $view ADVANCE SOURCE VERSIONS ($source = $target)")
    target
  }

  it("advances across a column comment edit") {
    pinned("svacd_doc_src", "svacd_doc_mv")
    sql("ALTER TABLE svacd_doc_src CHANGE COLUMN amount COMMENT 'amount in cents'")
    sql("INSERT INTO svacd_doc_src VALUES (3, 'a', 5, 'z')")
    val target = advance("svacd_doc_mv", "svacd_doc_src")
    assertMvCorrect("svacd_doc_mv", body("svacd_doc_src", target))
  }

  it("advances across columns the view does not read being added, renamed and dropped") {
    pinned("svacd_unread_src", "svacd_unread_mv")
    sql("ALTER TABLE svacd_unread_src ADD COLUMNS (extra INT)")
    sql("INSERT INTO svacd_unread_src VALUES (3, 'a', 5, 'z', 1)")
    sql("ALTER TABLE svacd_unread_src RENAME COLUMN note TO memo")
    sql("ALTER TABLE svacd_unread_src DROP COLUMN extra")
    sql("INSERT INTO svacd_unread_src VALUES (4, 'c', 30, 'w')")
    val target = advance("svacd_unread_mv", "svacd_unread_src")
    assertMvCorrect("svacd_unread_mv", body("svacd_unread_src", target))
  }

  it("refuses to advance across a rename of a column the view reads") {
    val pin = pinned("svacd_read_src", "svacd_read_mv")
    sql("ALTER TABLE svacd_read_src RENAME COLUMN amount TO cents")
    sql("INSERT INTO svacd_read_src VALUES (3, 'a', 5, 'z')")
    val error = intercept[Exception](advance("svacd_read_mv", "svacd_read_src"))
    Iterator
      .iterate[Throwable](error)(_.getCause)
      .takeWhile(_ != null)
      .map(_.getMessage)
      .mkString("\n") should include("changes schema between versions")
    assertMvCorrect("svacd_read_mv", body("svacd_read_src", pin))
  }
}
