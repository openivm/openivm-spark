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
  * refuses. Until that DROP, a refresh or ALTER of the view, and the refresh of a view that reads it, refuse before they
  * change anything and name that DROP and CREATE (#479).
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

  private def present(location: String): Boolean = {
    val path = new Path(location)
    path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path)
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
    dropped(sql("DROP MATERIALIZED VIEW default.lsp_b_sum CASCADE").collect()) shouldBe Seq(
      "materialized" -> "lsp_b_big"
    )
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

  it("refuses to refresh or alter a view whose storage was deleted, naming the DROP and CREATE that recover it") {
    build("lsp_g")
    val original = lose("lsp_g_sum", backing = false)
    sql("INSERT INTO lsp_g_src VALUES (6, 'e', 50)")
    Seq(
      "REFRESH MATERIALIZED VIEW lsp_g_sum",
      s"REFRESH MATERIALIZED VIEW lsp_g_sum EXPECT QUERY HASH '$Hash' IF EXISTS",
      "ALTER MATERIALIZED VIEW lsp_g_sum SET REFRESH POLICY FULL"
    ).foreach { statement =>
      withClue(statement) {
        val refused = intercept[IllegalStateException](sql(statement).collect()).getMessage
        refused should include(s"no Delta table is at ${original.location}: its storage was deleted")
        refused should include("Nothing was modified. Run DROP MATERIALIZED VIEW `")
        refused should endWith("lsp_g_sum` and CREATE it again")
      }
    }
    rows("lsp_g_sum") shouldBe Seq(original)
    Seq("lsp_g_sum", "lsp_g_sum__ivm_data").foreach(name => withClue(name)(registered(name) shouldBe true))
    present(original.location) shouldBe false
    sql("DROP MATERIALIZED VIEW lsp_g_sum").collect()
    create("lsp_g")
    exact("lsp_g")
  }

  it("names the DROP that also drops its readers, for the view and for the refresh of a view that reads it") {
    build("default.lsp_h", "default.lsp_h_big")
    val original = lose("default.lsp_h_sum", backing = true)
    val remedy =
      "Run DROP MATERIALIZED VIEW `default`.`lsp_h_sum` CASCADE, which also drops the views and streaming tables that read " +
        "it, and CREATE them again"
    val own = intercept[IllegalStateException](refreshMv("default.lsp_h_sum")).getMessage
    own should include(s"no Delta table is at ${original.location}")
    own should endWith(remedy)
    val reader = intercept[IllegalStateException](refreshMv("default.lsp_h_big")).getMessage
    reader should include("cannot read upstream materialized view `default`.`lsp_h_sum`")
    reader should endWith(remedy)
    rows("default.lsp_h_sum") shouldBe Seq(original)
    dropped(sql("DROP MATERIALIZED VIEW default.lsp_h_sum CASCADE").collect()) shouldBe Seq(
      "materialized" -> "lsp_h_big"
    )
    create("default.lsp_h", "default.lsp_h_big")
    exact("default.lsp_h", "default.lsp_h_big")
  }

  it("names removing the files left without a Delta table first, since DROP refuses while they remain") {
    build("lsp_i")
    val original = row("lsp_i_sum")
    delete(s"${original.location}/_delta_log")
    val refused = intercept[IllegalStateException](refreshMv("lsp_i_sum")).getMessage
    refused should include("files that OpenIVM did not record deleting remain there. Nothing was modified.")
    refused should endWith(
      s"Remove ${original.location}, then run DROP MATERIALIZED VIEW `lsp_i_sum` and CREATE it again"
    )
    intercept[Exception](sql("DROP MATERIALIZED VIEW lsp_i_sum").collect())
    rows("lsp_i_sum") shouldBe Seq(original)
    delete(original.location)
    sql("DROP MATERIALIZED VIEW lsp_i_sum").collect()
    create("lsp_i")
    exact("lsp_i")
  }

  it("keeps refusing a view whose location holds another Delta table as that other table") {
    build("lsp_j")
    val original = lose("lsp_j_sum", backing = false)
    spark.range(3).write.format("delta").save(original.location)
    val refused = intercept[IllegalStateException](refreshMv("lsp_j_sum")).getMessage
    refused should not include "no Delta table is at"
    refused should include("Delta table ID")
    rows("lsp_j_sum") shouldBe Seq(original)
    spark.read.format("delta").load(original.location).count() shouldBe 3L
  }
}
