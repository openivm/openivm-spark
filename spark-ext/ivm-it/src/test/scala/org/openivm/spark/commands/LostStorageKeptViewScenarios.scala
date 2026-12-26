package org.openivm.spark.commands

import java.io.File

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}
import org.openivm.spark.streaming.StreamingDependencyWitness

/** DDL outside OpenIVM can delete a materialized view's storage and keep the relations at its names: deleting the table
  * folder keeps its public view and backing table, and a lakehouse's DROP TABLE of the managed backing table takes the
  * storage with it and keeps the public view (#438). Under state sync, DROP MATERIALIZED VIEW proves the view from
  * OpenIVM's own row and its missing storage, as for a view whose relations went too (#433), and releases those
  * relations with the registration and the views that read it. A relation it cannot prove its own stays, and the DROP
  * refuses.
  */
abstract class LostStorageKeptViewScenarios extends IvmParitySpecBase("lost-storage-kept-view") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                  -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey         -> "false",
    FeatureGate.StreamingCheckpointArchiveUriKey -> new File(warehouseDir, "archive").toURI.toString
  )

  private val Hash  = "0123456789abcdef0123456789abcdef"
  private val props = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$Hash')"

  private def sums(src: String)   = s"SELECT k, SUM(v) AS total, COUNT(*) AS n FROM $src GROUP BY k"
  private def large(view: String) = s"SELECT k, total FROM $view WHERE total > 15"

  private def id(name: String): TableIdentifier = spark.sessionState.sqlParser.parseTableIdentifier(name)

  private def rows(view: String): Seq[MvMetadata] =
    Seq(id(view), MvCatalog.qualifiedName(spark, id(view)), TableIdentifier(id(view).table)).distinct
      .flatMap(MvCatalog.lookupStored(spark, _))

  private def row(view: String): MvMetadata = {
    val found = rows(view)
    found should have size 1
    found.head
  }

  /** Whether the session catalog registers `name`, also over storage that is gone. */
  private def registered(name: String): Boolean = spark.sessionState.catalog.tableExists(id(name))

  private def delete(location: String): Unit = {
    val path = new Path(location)
    path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, true) shouldBe true
  }

  private def retired(meta: MvMetadata): Boolean = StreamingDependencyWitness.retiredUnderRegistration(spark, meta)

  /** View `<tag>_sum` over source `<tag>_src`, and `readers` over the view. */
  private def create(tag: String, readers: String*): Unit = {
    sql(s"CREATE MATERIALIZED VIEW ${tag}_sum $props AS ${sums(s"${tag}_src")}")
    readers.foreach(reader => sql(s"CREATE MATERIALIZED VIEW $reader $props AS ${large(s"${tag}_sum")}"))
  }

  /** [[create]] over a new source, all refreshed after a change. */
  private def build(tag: String, readers: String*): Unit = {
    sql(s"CREATE TABLE ${tag}_src (id INT, k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO ${tag}_src VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 30), (4, 'c', 5)")
    create(tag, readers: _*)
    sql(s"INSERT INTO ${tag}_src VALUES (5, 'd', 40)")
    refreshMv(s"${tag}_sum")
    readers.foreach(refreshMv)
  }

  /** Deletes the storage of `view`, after its backing table when `backing`, and keeps its public view. */
  private def lose(view: String, backing: Boolean): MvMetadata = {
    val meta = row(view)
    if (backing) sql(s"DROP TABLE ${view}__ivm_data")
    delete(meta.location)
    meta
  }

  /** The view of `tag`, and its `readers`, are exact, and stay exact over changes and refreshes. */
  private def exact(tag: String, readers: String*): Unit = {
    def check(): Unit = {
      assertMvCorrect(s"${tag}_sum", sums(s"${tag}_src"))
      readers.foreach(reader => assertMvCorrect(reader, large(s"(${sums(s"${tag}_src")})")))
    }
    check()
    sql(s"INSERT INTO ${tag}_src VALUES (6, 'b', 7), (7, 'e', 50)")
    sql(s"DELETE FROM ${tag}_src WHERE id = 1")
    refreshMv(s"${tag}_sum")
    readers.foreach(refreshMv)
    check()
  }

  /** The dependents a DROP reports, by kind and the last part of their names. */
  private def dropped(result: Array[Row]): Seq[(String, String)] =
    result.toSeq.map(r => r.getString(1) -> r.getString(0).split('.').last)

  it("releases a view whose storage was deleted while its public view and backing table remain") {
    build("lsp_a")
    val original = lose("lsp_a_sum", backing = false)
    registered("lsp_a_sum__ivm_data") shouldBe true
    retired(original) shouldBe false
    dropped(sql("DROP MATERIALIZED VIEW lsp_a_sum").collect()) shouldBe empty
    Seq("lsp_a_sum", "lsp_a_sum__ivm_data").foreach(name => withClue(name)(registered(name) shouldBe false))
    rows("lsp_a_sum") shouldBe empty
    retired(original) shouldBe true
    create("lsp_a")
    exact("lsp_a")
  }

  it("releases a view whose backing table went with its storage while its public view remains, and its readers") {
    build("default.lsp_b", "default.lsp_b_big")
    val original = lose("default.lsp_b_sum", backing = true)
    dropped(sql("DROP MATERIALIZED VIEW default.lsp_b_sum").collect()) shouldBe Seq("materialized" -> "lsp_b_big")
    Seq("lsp_b_sum", "lsp_b_big").foreach { view =>
      withClue(view) {
        registered(s"default.$view") shouldBe false
        rows(s"default.$view") shouldBe empty
      }
    }
    retired(original) shouldBe true
    create("default.lsp_b", "default.lsp_b_big")
    exact("default.lsp_b", "default.lsp_b_big")
  }

  it("releases such a view by its bare name, after the view that reads it drops by itself") {
    build("lsp_c", "lsp_c_big")
    val original = lose("lsp_c_sum", backing = true)
    dropped(sql("DROP MATERIALIZED VIEW lsp_c_big").collect()) shouldBe empty
    rows("lsp_c_big") shouldBe empty
    rows("lsp_c_sum") shouldBe Seq(original)
    registered("lsp_c_sum") shouldBe true
    dropped(sql("DROP MATERIALIZED VIEW lsp_c_sum").collect()) shouldBe empty
    registered("lsp_c_sum") shouldBe false
    rows("lsp_c_sum") shouldBe empty
    retired(original) shouldBe true
    create("lsp_c", "lsp_c_big")
    exact("lsp_c", "lsp_c_big")
  }

  it("releases a view without a backing table whose storage was deleted while its table remains") {
    sql("CREATE TABLE default.lsp_d_src (id INT, k STRING, v INT) USING DELTA")
    sql("INSERT INTO default.lsp_d_src VALUES (1, 'a', 10), (2, 'b', 20)")
    sql("CREATE MATERIALIZED VIEW default.lsp_d_mv AS SELECT id, k, v FROM default.lsp_d_src").collect()
    val original = row("default.lsp_d_mv")
    original.usesBackingDataTable shouldBe false
    delete(original.location)
    sql("DROP MATERIALIZED VIEW default.lsp_d_mv").collect()
    registered("default.lsp_d_mv") shouldBe false
    rows("default.lsp_d_mv") shouldBe empty
    retired(original) shouldBe true
    sql("CREATE MATERIALIZED VIEW default.lsp_d_mv AS SELECT id, k, v FROM default.lsp_d_src").collect()
    sql("INSERT INTO default.lsp_d_src VALUES (3, 'c', 30)")
    refreshMv("default.lsp_d_mv")
    assertMvCorrect("default.lsp_d_mv", "SELECT id, k, v FROM default.lsp_d_src")
  }

  it("keeps relations at the view's names that it cannot prove its own, and retires nothing") {
    build("default.lsp_e")
    build("default.lsp_f")
    // A view at the public name that reads another table.
    val first = lose("default.lsp_e_sum", backing = true)
    sql("DROP VIEW default.lsp_e_sum")
    spark.sql("CREATE VIEW default.lsp_e_sum AS SELECT k FROM default.lsp_e_src")
    // The public view over a backing table that another location now holds.
    val second    = lose("default.lsp_f_sum", backing = true)
    val elsewhere = new File(warehouseDir, "lsp_f_elsewhere").toURI.toString
    spark.sql(
      s"CREATE TABLE default.lsp_f_sum__ivm_data USING DELTA LOCATION '$elsewhere' AS SELECT 'z' AS k, 1L AS total"
    )
    Seq("default.lsp_e_sum" -> first, "default.lsp_f_sum" -> second).foreach { case (view, original) =>
      withClue(view) {
        intercept[Exception](sql(s"DROP MATERIALIZED VIEW $view").collect())
        rows(view) shouldBe Seq(original)
        retired(original) shouldBe false
      }
    }
    spark.table("default.lsp_e_sum").count() shouldBe spark.table("default.lsp_e_src").count()
    spark.table("default.lsp_f_sum__ivm_data").collect() shouldBe Array(Row("z", 1L))
    registered("default.lsp_f_sum") shouldBe true
  }
}
