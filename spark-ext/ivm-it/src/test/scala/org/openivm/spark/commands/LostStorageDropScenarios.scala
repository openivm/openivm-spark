package org.openivm.spark.commands

import java.io.File

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  OpenIvmOrphanedRegistrationException,
  StreamingDependencyCatalog
}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}
import org.openivm.spark.streaming.{StreamingDependencyWitness, StreamingTableMetadata}

/** DDL outside OpenIVM can remove a materialized view's public view and backing table together with its storage, as a
  * lakehouse's DROP TABLE of a managed table does (#433). Its registration is then all that is left, and every refusal
  * of #377 names DROP MATERIALIZED VIEW to release it. Under state sync, that DROP proves the view from OpenIVM's own
  * row and its missing storage, records the retirement that a DROP deleting the storage itself would have, and drops
  * the views and streaming tables that read it, as any DROP does. It deletes nothing it does not own.
  */
abstract class LostStorageDropScenarios extends IvmParitySpecBase("lost-storage-drop") {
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

  private def rows(view: String): Seq[MvMetadata] = {
    val id = spark.sessionState.sqlParser.parseTableIdentifier(view)
    Seq(id, MvCatalog.qualifiedName(spark, id), TableIdentifier(id.table)).distinct
      .flatMap(MvCatalog.lookupStored(spark, _))
  }

  private def row(view: String): MvMetadata = {
    val found = rows(view)
    found should have size 1
    found.head
  }

  private def delete(location: String): Unit = {
    val path = new Path(location)
    path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, true) shouldBe true
  }

  private def retired(meta: MvMetadata): Boolean = StreamingDependencyWitness.retiredUnderRegistration(spark, meta)

  /** Source `<tag>_src` and view `<tag>_sum` over it. */
  private def create(tag: String, readers: String*): Unit = {
    sql(s"CREATE MATERIALIZED VIEW ${tag}_sum $props AS ${sums(s"${tag}_src")}")
    readers.foreach(reader => sql(s"CREATE MATERIALIZED VIEW $reader $props AS ${large(s"${tag}_sum")}"))
  }

  /** [[create]] over a new source, with `readers` over the view, all refreshed after a change. */
  private def build(tag: String, readers: String*): Unit = {
    sql(s"CREATE TABLE ${tag}_src (id INT, k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO ${tag}_src VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 30), (4, 'c', 5)")
    create(tag, readers: _*)
    sql(s"INSERT INTO ${tag}_src VALUES (5, 'd', 40)")
    refreshMv(s"${tag}_sum")
    readers.foreach(refreshMv)
  }

  /** Drops `view`'s public relations outside OpenIVM, and its storage with them. Returns its row. */
  private def lose(view: String): MvMetadata = {
    val meta = row(view)
    if (meta.usesBackingDataTable) {
      sql(s"DROP VIEW $view")
      sql(s"DROP TABLE ${view}__ivm_data")
    } else sql(s"DROP TABLE $view")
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

  /** `statement` refuses typed for the orphaned `view`, naming the DROP that releases it. */
  private def refuses(statement: String, view: String): Unit = {
    val failure = intercept[Exception](sql(statement).collect())
    withClue(s"$statement: ${failure.getMessage}: ") {
      Iterator
        .iterate[Throwable](failure)(_.getCause)
        .takeWhile(_ != null)
        .collectFirst { case orphaned: OpenIvmOrphanedRegistrationException => orphaned.view }
        .exists(_.endsWith(s"`${view.split('.').last}`")) shouldBe true
      failure.getMessage should include("DROP MATERIALIZED VIEW")
    }
  }

  /** The dependents a DROP reports, by kind and the last part of their names. */
  private def dropped(result: Array[Row]): Seq[(String, String)] =
    result.toSeq.map(r => r.getString(1) -> r.getString(0).split('.').last)

  private def stream(statement: String): Unit = {
    val query = spark.streams.get(sql(statement).head().getAs[String]("query_id"))
    try query.processAllAvailable()
    finally query.stop()
  }

  it("retires a view whose relations and storage were dropped outside OpenIVM") {
    build("default.lsd_a")
    val original = lose("default.lsd_a_sum")
    refuses("REFRESH MATERIALIZED VIEW default.lsd_a_sum", "default.lsd_a_sum")
    retired(original) shouldBe false
    dropped(sql("DROP MATERIALIZED VIEW default.lsd_a_sum").collect()) shouldBe empty
    rows("default.lsd_a_sum") shouldBe empty
    retired(original) shouldBe true
    create("default.lsd_a")
    exact("default.lsd_a")
  }

  it("drops the views that read such a view with it") {
    build("default.lsd_b", "default.lsd_b_big", "default.lsd_b_top")
    lose("default.lsd_b_sum")
    refuses("REFRESH MATERIALIZED VIEW default.lsd_b_big", "default.lsd_b_sum")
    dropped(sql("DROP MATERIALIZED VIEW default.lsd_b_sum CASCADE").collect()).sorted shouldBe
      Seq("materialized" -> "lsd_b_big", "materialized" -> "lsd_b_top")
    Seq("lsd_b_sum", "lsd_b_big", "lsd_b_top").foreach { view =>
      withClue(view) {
        rows(s"default.$view") shouldBe empty
        spark.catalog.tableExists(s"default.$view") shouldBe false
      }
    }
    create("default.lsd_b", "default.lsd_b_big", "default.lsd_b_top")
    exact("default.lsd_b", "default.lsd_b_big", "default.lsd_b_top")
  }

  it("drops a view that reads such a view by itself, and leaves that view's registration to its own DROP") {
    build("lsd_c", "lsd_c_big")
    val original = lose("lsd_c_sum")
    dropped(sql("DROP MATERIALIZED VIEW lsd_c_big").collect()) shouldBe empty
    rows("lsd_c_big") shouldBe empty
    spark.catalog.tableExists("lsd_c_big") shouldBe false
    rows("lsd_c_sum") shouldBe Seq(original)
    retired(original) shouldBe false
    refuses("REFRESH MATERIALIZED VIEW lsd_c_sum", "lsd_c_sum")
    sql("DROP MATERIALIZED VIEW lsd_c_sum").collect()
    rows("lsd_c_sum") shouldBe empty
    retired(original) shouldBe true
    create("lsd_c", "lsd_c_big")
    exact("lsd_c", "lsd_c_big")
  }

  it("drops a streaming table that reads such a view with it") {
    sql("CREATE TABLE lsd_d_src (id INT, k STRING, v INT) USING DELTA")
    sql("INSERT INTO lsd_d_src VALUES (1, 'a', 10), (2, 'b', 20)")
    sql("CREATE MATERIALIZED VIEW lsd_d_mv AS SELECT id, k, v FROM lsd_d_src").collect()
    stream("CREATE STREAMING TABLE lsd_d_st AS SELECT id, v FROM STREAM lsd_d_mv")
    val child    = StreamingTableMetadata.resolveDeltaTarget(spark, Seq("lsd_d_st"), requireTableIdMarker = true)
    val original = row("lsd_d_mv")
    sql("DROP TABLE lsd_d_mv")
    delete(original.location)
    dropped(sql("DROP MATERIALIZED VIEW lsd_d_mv CASCADE").collect()) shouldBe Seq("streaming" -> "lsd_d_st")
    spark.catalog.tableExists("lsd_d_st") shouldBe false
    StreamingDependencyCatalog.lookup(spark, child.identity) shouldBe empty
    rows("lsd_d_mv") shouldBe empty
    retired(original) shouldBe true
    sql("CREATE MATERIALIZED VIEW lsd_d_mv AS SELECT id, k, v FROM lsd_d_src").collect()
    stream("CREATE STREAMING TABLE lsd_d_st AS SELECT id, v FROM STREAM lsd_d_mv")
    assertMvCorrect("lsd_d_st", "SELECT id, v FROM lsd_d_src")
  }

  it("retires a view that reads another, dropped outside OpenIVM, with the DROP of the view it reads") {
    build("default.lsd_e", "default.lsd_e_big")
    val reader = lose("default.lsd_e_big")
    dropped(sql("DROP MATERIALIZED VIEW default.lsd_e_sum CASCADE").collect()) shouldBe Seq(
      "materialized" -> "lsd_e_big"
    )
    rows("default.lsd_e_sum") shouldBe empty
    rows("default.lsd_e_big") shouldBe empty
    retired(reader) shouldBe true
    create("default.lsd_e", "default.lsd_e_big")
    exact("default.lsd_e", "default.lsd_e_big")
  }

  it("retires a view whose backing table outlived its storage, and releases that registration") {
    build("default.lsd_f")
    val original = row("default.lsd_f_sum")
    val backing  = TableIdentifier("lsd_f_sum__ivm_data", Some("default"))
    sql("DROP VIEW default.lsd_f_sum")
    delete(original.location)
    spark.sessionState.catalog.tableExists(backing) shouldBe true
    sql("DROP MATERIALIZED VIEW default.lsd_f_sum").collect()
    spark.sessionState.catalog.tableExists(backing) shouldBe false
    rows("default.lsd_f_sum") shouldBe empty
    retired(original) shouldBe true
    create("default.lsd_f")
    exact("default.lsd_f")
  }

  it("keeps a table that took over the location of such a view, and retires nothing") {
    build("default.lsd_g")
    val original = lose("default.lsd_g_sum")
    spark.sql(s"CREATE TABLE default.lsd_g_other USING DELTA LOCATION '${original.location}' AS SELECT 1 AS id")
    val foreign = DeltaTableVersion.requireSnapshot(spark, original.location)
    intercept[Exception](sql("DROP MATERIALIZED VIEW default.lsd_g_sum").collect())
    val after = DeltaTableVersion.requireSnapshot(spark, original.location)
    (after.metadata.id, after.version) shouldBe ((foreign.metadata.id, foreign.version))
    spark.table("default.lsd_g_other").collect() shouldBe Array(Row(1))
    rows("default.lsd_g_sum") shouldBe Seq(original)
    retired(original) shouldBe false
  }
}
