package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{CreatePublicationLedger, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.util.UUID

class OwnedInnerLifecycleCdfSpec extends IvmParitySpecBase("owned-inner-lifecycle") with CdfMode {

  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf + (OwnedInnerView.EnabledKey -> "true")

  private def id(table: String) = TableIdentifier(table, Some("default"))

  private def query(p: String): String =
    s"""WITH daily AS (
       |SELECT k, MIN(v) AS lo, MAX(v) AS hi FROM ${p}_src GROUP BY k)
       |SELECT d.k, SUM(d.hi) AS total FROM daily d JOIN ${p}_dim r ON d.k = r.k GROUP BY d.k""".stripMargin

  private def sources(p: String): Unit = {
    sql(s"CREATE TABLE ${p}_src (k INT NOT NULL, v INT) USING DELTA")
    sql(s"CREATE TABLE ${p}_dim (k INT) USING DELTA")
    sql(s"INSERT INTO ${p}_src VALUES (1, 2), (1, 7), (2, 4)")
    sql(s"INSERT INTO ${p}_dim VALUES (1), (1), (2)")
  }

  private def cutOf(text: String) = {
    val analyzed                = spark.sql(text).queryExecution.analyzed
    val (names, schemas, _, _)  = MvCommandHelper.collectSourceSchemas(analyzed)
    (analyzed, CdfCreateSnapshots.capture(spark, names, schemas, Nil, analyzed))
  }

  /** A child for `p`'s view, as a CREATE makes one before it publishes the view. */
  private def child(p: String): (OwnedInnerPlan, OwnedInnerView.Owner, MvMetadata) = {
    val (analyzed, cut) = cutOf(query(p))
    val split           = OwnedInnerAggregate.analyze(spark, query(p), analyzed, cut).get
    val owner           = OwnedInnerView.Owner(id(s"${p}_view"), UUID.randomUUID().toString)
    val name            = OwnedInnerLifecycle.childName(owner.name, owner.generation)
    (split, owner, OwnedInnerLifecycle.internally(split.createChild(spark, name, cut, Some(owner))))
  }

  /** `p`'s view with its child. */
  private def pair(p: String): MvMetadata = {
    sources(p)
    paired(p)
  }

  private def paired(p: String): MvMetadata = {
    sql(s"CREATE MATERIALIZED VIEW ${p}_view REFRESH POLICY INCREMENTAL STRICT AS ${query(p)}")
    assertMvCorrect(s"${p}_view", query(p))
    childOf(p)
  }

  private def childOf(p: String): MvMetadata =
    MvCatalog.lookup(spark, OwnedInnerView.binding(MvCatalog.lookup(spark, id(s"${p}_view")).get).get.child).get

  private def refreshed(p: String, text: String): Unit = {
    sql(s"INSERT INTO ${p}_src VALUES (1, 50), (2, 1), (3, 9)")
    sql(s"INSERT INTO ${p}_dim VALUES (3)")
    sql(s"REFRESH MATERIALIZED VIEW ${p}_view")
    assertMvCorrect(s"${p}_view", text)
  }

  private def exists(meta: MvMetadata): Boolean = {
    val path = new Path(meta.location)
    val all = Seq(
      path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path),
      spark.sessionState.catalog.tableExists(meta.name),
      MvCatalog.lookup(spark, meta.name).isDefined
    )
    all.distinct should have size 1
    all.head
  }

  private def plain(p: String): String = s"SELECT k, v FROM ${p}_src WHERE v > 2"

  private def replace(p: String, text: String): Unit =
    sql(s"CREATE OR REPLACE MATERIALIZED VIEW ${p}_view REFRESH POLICY INCREMENTAL STRICT AS $text")

  // Another result of the same shape, so that the view needs another child.
  private def other(p: String): String = query(p).replace("SUM(d.hi)", "SUM(d.hi - d.lo)").replace("MAX(v)", "MAX(v + 1)")

  it("drops the child with its view, and no other view's") {
    val inner = pair("oil_drop")
    val other = pair("oil_drop_view__inner_x")
    sql("DROP MATERIALIZED VIEW oil_drop_view")
    exists(inner) shouldBe false
    exists(other) shouldBe true
  }

  it("drops the child when the view is dropped with what it reads") {
    sql("CREATE TABLE oil_casc_raw (k INT NOT NULL, v INT) USING DELTA")
    sql("INSERT INTO oil_casc_raw VALUES (1, 2), (2, 4)")
    sources("oil_casc")
    sql("DROP TABLE oil_casc_dim")
    sql("CREATE MATERIALIZED VIEW oil_casc_dim REFRESH POLICY INCREMENTAL STRICT AS SELECT k FROM oil_casc_raw")
    sql("DROP TABLE oil_casc_src")
    sql("CREATE MATERIALIZED VIEW oil_casc_src REFRESH POLICY INCREMENTAL STRICT AS SELECT k, v FROM oil_casc_raw")
    val inner = paired("oil_casc")
    sql("DROP MATERIALIZED VIEW oil_casc_src CASCADE").collect().map(_.getString(0)).toSeq shouldBe
      Seq("spark_catalog.default.oil_casc_view")
    exists(inner) shouldBe false
  }

  it("drops the child once a replacement without one is published, and not before") {
    val inner = pair("oil_swap")
    CommandConcurrencyInjection.withReplaceSwapPoint(published => if (published) exists(inner) shouldBe true)(
      replace("oil_swap", plain("oil_swap"))
    )
    exists(inner) shouldBe false
    assertMvCorrect("oil_swap_view", plain("oil_swap"))
  }

  it("gives each replacement its own child, and the first one to a view without") {
    sources("oil_next")
    replace("oil_next", plain("oil_next"))
    replace("oil_next", query("oil_next"))
    val first = childOf("oil_next")
    refreshed("oil_next", query("oil_next"))
    replace("oil_next", other("oil_next"))
    exists(first) shouldBe false
    exists(childOf("oil_next")) shouldBe true
    refreshed("oil_next", other("oil_next"))
  }

  it("only refreshes a view whose SQL a replacement repeats") {
    val inner = pair("oil_same")
    def table = MvCatalog.lookup(spark, id("oil_same_view")).get.properties(MvMetadata.TargetDeltaTableIdKey)
    val before = table
    Seq("CREATE OR REPLACE MATERIALIZED VIEW", "CREATE MATERIALIZED VIEW IF NOT EXISTS").foreach { create =>
      sql(s"$create oil_same_view REFRESH POLICY INCREMENTAL STRICT AS ${query("oil_same")}")
      table shouldBe before
      exists(inner) shouldBe true
    }
  }

  private def children(p: String): Seq[String] =
    MvCatalog.list(spark).map(_.name.table).filter(_.startsWith(s"${p}_view__inner_"))

  it("keeps the view and its child when a replacement fails") {
    val inner = pair("oil_undo")
    Seq(plain("oil_undo"), other("oil_undo")).foreach { text =>
      an[IllegalStateException] should be thrownBy CommandConcurrencyInjection.withBeforeReplacePublication(
        throw new IllegalStateException("stop")
      )(replace("oil_undo", text))
      children("oil_undo") shouldBe Seq(inner.name.table)
      refreshed("oil_undo", query("oil_undo"))
    }
  }

  it("recovers a stopped replacement with the child that its view reads") {
    for (swapped <- Seq(false, true); next <- Seq(plain _, other _)) {
      val p     = s"oil_stop_${swapped}_${if (next("") == plain("")) "plain" else "other"}"
      val inner = pair(p)
      a[SimulatedReplaceCrash] should be thrownBy CommandConcurrencyInjection.withReplaceSwapPoint(published =>
        if (published == swapped) throw new SimulatedReplaceCrash
      )(replace(p, next(p)))
      exists(inner) shouldBe true
      OwnedInnerLifecycle.forgetForTesting(spark)
      refreshed(p, if (swapped) next(p) else query(p))
      exists(inner) shouldBe !swapped
      children(p) should have size (if (swapped && next(p) == plain(p)) 0 else 1)
    }
  }

  it("removes the children that stopped commands left, by their own record of the view") {
    val current      = pair("oil_left")
    val (_, _, left) = child("oil_left")
    // One that stopped before its registration.
    val (_, _, bare) = child("oil_left")
    MvCatalog.removeStored(spark, bare.name)
    val stranger = OwnedInnerLifecycle.childName(id("oil_left_view"), UUID.randomUUID().toString)
    val beside = new File(new File(bare.location).getParent, stranger.table)
    sql(s"CREATE TABLE ${stranger.table} USING DELTA LOCATION '$beside' AS SELECT 1 AS k")
    OwnedInnerLifecycle.forgetForTesting(spark)
    sql("REFRESH MATERIALIZED VIEW oil_left_view")
    exists(left) shouldBe false
    exists(bare) shouldBe false
    exists(current) shouldBe true
    spark.table(stranger.table).count() shouldBe 1L
  }

  it("removes the child of a view whose CREATE or DROP stopped") {
    sources("oil_gone")
    val (_, _, inner) = child("oil_gone")
    sql("DROP MATERIALIZED VIEW IF EXISTS oil_gone_view")
    exists(inner) shouldBe false
  }

  it("builds the view and a child again when its CREATE stopped after the load") {
    val stopped = pair("oil_load")
    val view    = MvCatalog.lookup(spark, id("oil_load_view")).get
    MvCatalog.removeStored(spark, view.name)
    CreatePublicationLedger.forget(spark, view.location, view.properties(MvMetadata.TargetDeltaTableIdKey))
    sql("INSERT INTO oil_load_src VALUES (1, 30), (2, 1)")
    val current = paired("oil_load")
    exists(stopped) shouldBe false
    exists(current) shouldBe true
  }

  it("keeps a child that the served table names when the state is older") {
    val inner = pair("oil_old")
    MvCatalog.removeStored(spark, id("oil_old_view"))
    OwnedInnerLifecycle.settle(spark, Seq(id("oil_old_view")))
    exists(inner) shouldBe true
  }

  it("reads the child's changes after its table was compacted and vacuumed") {
    val inner = pair("oil_keep")
    (1 to 2).foreach { _ =>
      refreshed("oil_keep", query("oil_keep"))
      sql(s"OPTIMIZE ${inner.name.table}")
      sql(s"VACUUM ${inner.name.table}")
    }
    refreshed("oil_keep", query("oil_keep"))
    exists(inner) shouldBe true
  }

  it("lists the view and not its child") {
    pair("oil_see")
    Seq("SHOW TABLES", "SHOW TABLE EXTENDED IN default LIKE '*'").foreach { listing =>
      val names = sql(listing).collect().map(_.getString(1))
      names.filter(_.startsWith("oil_see_view__inner_")) shouldBe empty
      names should contain("oil_see_view")
    }
  }

  it("refuses statements on the child") {
    val name = pair("oil_own").name.table
    Seq(
      s"DROP MATERIALIZED VIEW $name",
      s"REFRESH MATERIALIZED VIEW $name",
      s"ALTER MATERIALIZED VIEW $name SET REFRESH POLICY FULL",
      s"CREATE OR REPLACE MATERIALIZED VIEW $name AS SELECT 1 AS k",
      s"CREATE MATERIALIZED VIEW oil_own_reader AS SELECT k FROM $name"
    ).foreach { statement =>
      withClue(s"$statement: ") {
        (the[AnalysisException] thrownBy sql(statement)).getMessage should include("a part of")
      }
    }
    MvCatalog.lookup(spark, id("oil_own_reader")) shouldBe empty
  }
}
