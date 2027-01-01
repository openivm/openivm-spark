package org.openivm.spark.common.rocksdb

import org.openivm.spark.common.SourceColumnIdentity
import org.openivm.spark.parity.base.CdfMode

/** Rewrites of a column-mapped source that leave a column a view reads under its name but on another physical column,
  * or on none for a while, under a DDL that ends byte-identical, and sources replaced by a table with the same schema.
  * A REFRESH recomputes such a view or, under INCREMENTAL STRICT, refuses it, and restating its definition with
  * `CREATE OR REPLACE` rebuilds it. Columns a view does not read never take part.
  */
class ColumnMappingRenameSpec extends ColumnMappingReAddScenarios("column-mapping-rename") with CdfMode {
  override protected def rebuildReason: String = "cdf_rebaseline"

  private val Columns = "id INT, a INT, b INT, c INT"

  private def source(src: String, mapped: Boolean, statement: String = "CREATE TABLE"): Unit =
    if (mapped) mappedSource(src, Columns, statement)
    else run(s"$statement $src ($Columns) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")

  private def build(src: String, views: Seq[(String, String)], mapped: Boolean = true): Unit = {
    source(src, mapped)
    run(s"INSERT INTO $src VALUES (1, 1, 10, 100), (2, 1, 20, 200), (3, 2, 30, 300), (4, 3, 40, 400)")
    views.foreach { case (mv, query) => createView(mv, query, policy(mv)) }
    run(s"INSERT INTO $src VALUES (5, 4, 50, 500)")
    views.foreach { case (mv, query) => assertRefresh(mv, query, "incremental_executed") }
  }

  private def swapNames(src: String): Unit =
    Seq(
      s"ALTER TABLE $src RENAME COLUMN a TO tmp_swap",
      s"ALTER TABLE $src RENAME COLUMN b TO a",
      s"ALTER TABLE $src RENAME COLUMN tmp_swap TO b"
    ).foreach(run)

  // Renames keep column positions, so moving `a` back after `id` restores the DDL with `a` and `b` swapped.
  private def swap(src: String): Unit = {
    swapNames(src)
    run(s"ALTER TABLE $src ALTER COLUMN a AFTER id")
  }

  private def renameAddDrop(src: String): Unit =
    Seq(
      s"ALTER TABLE $src RENAME COLUMN c TO c_old",
      s"ALTER TABLE $src ADD COLUMNS (c INT)",
      s"ALTER TABLE $src DROP COLUMN c_old"
    ).foreach(run)

  private def roundTrip(src: String): Unit =
    Seq(s"ALTER TABLE $src RENAME COLUMN a TO a_away", s"ALTER TABLE $src RENAME COLUMN a_away TO a").foreach(run)

  // The replacement is a new Delta table with the same schema and other rows, dropped and created again at the same
  // location: its two inserts bring the new log back to the version the views consumed, so only the table ID tells the
  // tables apart. A CREATE OR REPLACE TABLE continues the log instead, and is read as the difference of its rows.
  private def replaceSource(mapped: Boolean): String => Unit = src => {
    run(s"DROP TABLE $src")
    source(src, mapped)
    run(s"INSERT INTO $src VALUES (1, 1, 11, 110), (2, 2, 22, 220)")
    run(s"INSERT INTO $src VALUES (9, 3, 90, 900)")
  }

  private def remapped(columns: String): Seq[String] =
    Seq(SourceColumnIdentity.Reason, s"columns $columns changed physical identity")

  /** After `rewrite`, `recomputed` recomputes on REFRESH and then survives a restated definition in place, `replaced`
    * is rebuilt by the restated definition, and the STRICT view refuses the REFRESH with every `refusal` fragment and
    * is then rebuilt.
    */
  private def recovers(
      src: String,
      recomputed: (String, String),
      replaced: (String, String),
      strict: (String, String),
      refusal: Seq[String],
      restart: Boolean = false,
      mapped: Boolean = true
  )(rewrite: String => Unit): Unit = {
    val views = Seq(recomputed, replaced, strict)
    build(src, views, mapped)
    val ddl = spark.table(src).schema.toDDL
    rewrite(src)
    spark.table(src).schema.toDDL shouldBe ddl
    if (restart) restoreFromStateSync()

    val (mv, query) = recomputed
    assertRefresh(mv, query, "full_refresh_executed", Some(rebuildReason))
    val kept = mvDataLocation(mv)
    replaceView(mv, query, policy(mv))
    mvDataLocation(mv) shouldBe kept
    assertMvCorrect(mv, query)

    assertRefused(strict._1, ("INCREMENTAL STRICT refuses a full refresh" +: refusal): _*)
    Seq(replaced, strict).foreach { case (mv, query) =>
      val stale = mvDataLocation(mv)
      replaceView(mv, query, policy(mv))
      mvDataLocation(mv) should not be stale
      assertMvCorrect(mv, query)
    }

    run(s"INSERT INTO $src VALUES (6, 5, 60, 600)")
    views.foreach { case (mv, query) => assertRefresh(mv, query, "incremental_executed") }
  }

  it("recovers views over two columns swapped by renames and a reorder") {
    val src = "cmrn_swap"
    recovers(
      src,
      recomputed = s"${src}_agg" -> s"SELECT a, COUNT(*) AS n, SUM(b) AS s FROM $src GROUP BY a",
      replaced = s"${src}_proj"  -> s"SELECT id, a, b FROM $src WHERE b > 0",
      strict = s"${src}_strict"  -> s"SELECT a, COUNT(*) AS n, SUM(b) AS s FROM $src GROUP BY a",
      refusal = remapped("a, b")
    )(swap)
  }

  it("recovers views over a column renamed away, added again and dropped under its old name, after a restart") {
    val src = "cmrn_readd"
    recovers(
      src,
      recomputed = s"${src}_agg" -> s"SELECT a, COUNT(*) AS n, SUM(c) AS total FROM $src GROUP BY a",
      replaced = s"${src}_proj"  -> s"SELECT id, c FROM $src",
      strict = s"${src}_strict"  -> s"SELECT id, c FROM $src",
      refusal = remapped("c"),
      restart = true
    )(renameAddDrop)
  }

  it("recovers views over a column renamed away and back") {
    val src = "cmrn_trip"
    recovers(
      src,
      recomputed = s"${src}_agg" -> s"SELECT a, COUNT(*) AS n, SUM(c) AS total FROM $src GROUP BY a",
      replaced = s"${src}_proj"  -> s"SELECT id, a FROM $src",
      strict = s"${src}_strict"  -> s"SELECT id, a FROM $src",
      refusal = remapped("a")
    )(roundTrip)
  }

  it("recovers views over a column-mapped source replaced by a table with the same schema") {
    val src = "cmrn_rplm"
    recovers(
      src,
      recomputed = s"${src}_agg" -> s"SELECT a, COUNT(*) AS n, SUM(b) AS s FROM $src GROUP BY a",
      replaced = s"${src}_proj"  -> s"SELECT id, a, b FROM $src",
      strict = s"${src}_strict"  -> s"SELECT id, a, b FROM $src",
      refusal = Seq("source_identity_changed")
    )(replaceSource(mapped = true))
  }

  it("recovers views over a source without column mapping replaced by a table with the same schema") {
    val src = "cmrn_rplp"
    recovers(
      src,
      recomputed = s"${src}_agg" -> s"SELECT a, COUNT(*) AS n, SUM(b) AS s FROM $src GROUP BY a",
      replaced = s"${src}_proj"  -> s"SELECT id, a, b FROM $src",
      strict = s"${src}_strict"  -> s"SELECT id, a, b FROM $src",
      refusal = Seq("source_identity_changed"),
      mapped = false
    )(replaceSource(mapped = false))
  }

  it("refuses an INCREMENTAL STRICT view after the columns it reads swap names in place") {
    val src         = "cmrn_inplace"
    val (mv, query) = s"${src}_strict" -> s"SELECT a, COUNT(*) AS n, SUM(b) AS s FROM $src GROUP BY a"
    build(src, Seq(mv -> query))
    swapNames(src)
    run(s"INSERT INTO $src VALUES (6, 5, 60, 600)")
    assertRefused(mv)
  }

  it("refuses views over a column they read once it is renamed") {
    val src = "cmrn_ren"
    val views = Seq(
      s"${src}_agg"    -> s"SELECT a, COUNT(*) AS n, SUM(b) AS s FROM $src GROUP BY a",
      s"${src}_strict" -> s"SELECT id, a FROM $src"
    )
    build(src, views)
    run(s"ALTER TABLE $src RENAME COLUMN a TO a_new")
    run(s"INSERT INTO $src VALUES (6, 5, 60, 600)")
    views.foreach { case (mv, _) => assertRefused(mv) }
  }

  it("keeps a restated view when a column it does not read is first dropped and added again") {
    val src         = "cmrn_keep"
    val (mv, query) = s"${src}_proj" -> s"SELECT id, a FROM $src"
    build(src, Seq(mv -> query))
    reAdd(src)
    run(s"INSERT INTO $src VALUES (6, 5, 60, 600)")
    val (location, version) = (mvDataLocation(mv), mvDataVersion(mv))
    replaceView(mv, query, policy(mv))
    mvDataLocation(mv) shouldBe location
    mvDataVersion(mv) should be > version
    assertMvCorrect(mv, query)
    run(s"INSERT INTO $src VALUES (7, 5, 70, 700)")
    assertRefresh(mv, query, "incremental_executed")
  }

  it("refreshes a view exactly after a column it does not read is renamed") {
    val src         = "cmrn_unread"
    val (mv, query) = s"${src}_agg" -> s"SELECT a, COUNT(*) AS n, SUM(b) AS s FROM $src GROUP BY a"
    build(src, Seq(mv -> query))
    run(s"ALTER TABLE $src RENAME COLUMN c TO c_renamed")
    run(s"INSERT INTO $src VALUES (6, 5, 60, 600)")
    assertRefresh(mv, query, "incremental_executed")
  }

  it("keeps a view through a restated definition when its source only changed rows") {
    val src = "cmrn_dml"
    val views = Seq(
      s"${src}_agg"    -> s"SELECT a, COUNT(*) AS n, SUM(b) AS s FROM $src GROUP BY a",
      s"${src}_strict" -> s"SELECT id, a, b, c FROM $src WHERE b > 0"
    )
    build(src, views)
    run(s"INSERT INTO $src VALUES (6, 1, 60, 600)")
    run(s"UPDATE $src SET b = b + 1 WHERE id = 2")
    views.foreach { case (mv, query) =>
      val (location, version) = (mvDataLocation(mv), mvDataVersion(mv))
      replaceView(mv, query, policy(mv))
      mvDataLocation(mv) shouldBe location
      mvDataVersion(mv) should be > version
      assertMvCorrect(mv, query)
    }
    run(s"INSERT INTO $src VALUES (7, 1, 70, 700)")
    views.foreach { case (mv, query) =>
      assertRefresh(mv, query, "incremental_executed")
    }
  }
}
