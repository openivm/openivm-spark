package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{MvCatalog, MvMetadata, RefreshPolicy, RewriteLineage}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.util.UUID

class OwnedInnerLifecycleCdfSpec extends IvmParitySpecBase("owned-inner-lifecycle") with CdfMode {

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
    val analyzed               = spark.sql(text).queryExecution.analyzed
    val (names, schemas, _, _) = MvCommandHelper.collectSourceSchemas(analyzed)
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
    val (split, owner, inner) = child(p)
    val outer                 = split.outerSql(inner.name)
    CreateMaterializedViewCommand(
      owner.name,
      spark.sessionState.sqlParser.parsePlan(outer),
      Map.empty,
      ifNotExists = false,
      provider = None,
      originalQueryText = outer,
      refreshPolicy = RefreshPolicy.IncrementalStrict,
      inputDefaults = false,
      authoredQueryText = Some(query(p)),
      ownedInputCut = Some(cutOf(outer)._2),
      ownedBinding = Some(
        OwnedInnerView.Binding(
          owner,
          inner.name,
          inner.properties(MvMetadata.TargetDeltaTableIdKey),
          inner.location,
          RewriteLineage.sha256Utf8(inner.querySql),
          query(p),
          outer
        )
      )
    ).run(spark)
    assertMvCorrect(s"${p}_view", query(p))
    inner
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

  private def replace(p: String): Unit =
    sql(s"CREATE OR REPLACE MATERIALIZED VIEW ${p}_view REFRESH POLICY INCREMENTAL STRICT AS ${plain(p)}")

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
    val (split, owner, inner) = child("oil_casc")
    val outer                 = split.outerSql(inner.name)
    sql(s"CREATE MATERIALIZED VIEW ${owner.name.table} REFRESH POLICY INCREMENTAL STRICT AS $outer")
    sql("DROP MATERIALIZED VIEW oil_casc_src CASCADE").collect().map(_.getString(0)).toSeq shouldBe
      Seq("spark_catalog.default.oil_casc_view")
    exists(inner) shouldBe false
  }

  it("drops the child once a replacement without one is published, and not before") {
    val inner = pair("oil_swap")
    CommandConcurrencyInjection.withReplaceSwapPoint(published => if (published) exists(inner) shouldBe true)(
      replace("oil_swap")
    )
    exists(inner) shouldBe false
    assertMvCorrect("oil_swap_view", plain("oil_swap"))
  }

  it("only refreshes a view whose SQL a replacement repeats") {
    val inner  = pair("oil_same")
    def table  = MvCatalog.lookup(spark, id("oil_same_view")).get.properties(MvMetadata.TargetDeltaTableIdKey)
    val before = table
    Seq("CREATE OR REPLACE MATERIALIZED VIEW", "CREATE MATERIALIZED VIEW IF NOT EXISTS").foreach { create =>
      sql(s"$create oil_same_view REFRESH POLICY INCREMENTAL STRICT AS ${query("oil_same")}")
      table shouldBe before
      exists(inner) shouldBe true
    }
  }

  it("keeps the view and its child when a replacement fails") {
    val inner = pair("oil_undo")
    an[IllegalStateException] should be thrownBy CommandConcurrencyInjection.withBeforeReplacePublication(
      throw new IllegalStateException("stop")
    )(replace("oil_undo"))
    exists(inner) shouldBe true
    assertMvCorrect("oil_undo_view", query("oil_undo"))
  }

  it("recovers a stopped replacement with the child that its view reads") {
    Seq(false, true).foreach { swapped =>
      val p     = s"oil_stop_$swapped"
      val inner = pair(p)
      a[SimulatedReplaceCrash] should be thrownBy CommandConcurrencyInjection.withReplaceSwapPoint(published =>
        if (published == swapped) throw new SimulatedReplaceCrash
      )(replace(p))
      exists(inner) shouldBe true
      OwnedInnerLifecycle.forgetForTesting(spark)
      sql(s"REFRESH MATERIALIZED VIEW ${p}_view")
      exists(inner) shouldBe !swapped
      assertMvCorrect(s"${p}_view", if (swapped) plain(p) else query(p))
    }
  }

  it("removes the children that stopped commands left, by their own record of the view") {
    val current      = pair("oil_left")
    val (_, _, left) = child("oil_left")
    // One that stopped before its registration.
    val (_, _, bare) = child("oil_left")
    MvCatalog.removeStored(spark, bare.name)
    val stranger = OwnedInnerLifecycle.childName(id("oil_left_view"), UUID.randomUUID().toString)
    sql(
      s"CREATE TABLE ${stranger.table} USING DELTA LOCATION '${new File(bare.location).getParent}/${stranger.table}' " +
        "AS SELECT 1 AS k"
    )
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

  it("keeps a child that the served table names when the state is older") {
    val inner = pair("oil_old")
    MvCatalog.removeStored(spark, id("oil_old_view"))
    OwnedInnerLifecycle.settle(spark, Seq(id("oil_old_view")))
    exists(inner) shouldBe true
  }

  it("shows users the view they wrote and not its child") {
    val inner = pair("oil_see")
    Seq("SHOW TABLES", "SHOW TABLE EXTENDED IN default LIKE '*'").foreach { listing =>
      val names = sql(listing).collect().map(_.getString(1))
      names.filter(_.startsWith("oil_see_view__inner_")) shouldBe empty
      names should contain("oil_see_view")
    }
    Seq("SHOW CREATE TABLE", "DESCRIBE EXTENDED", "SHOW TBLPROPERTIES").foreach { statement =>
      sql(s"$statement oil_see_view").collect().mkString("\n") should not include inner.name.table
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
