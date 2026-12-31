package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.clustering.ClusteringMetadataDomain
import org.apache.spark.sql.types.{DecimalType, DoubleType, LongType, StructType}
import org.openivm.spark.common.{MvCatalog, RefreshPolicy, RefreshTypeCode}
import org.openivm.spark.compiler.SparkExpressionPrepass
import org.scalatest.Inspectors.forEvery

/** A same-SQL CREATE OR REPLACE, or a refresh, of a view whose recorded projection an earlier build left apart from
  * this build's, and whose backing table keeps partition columns, clustering, NOT NULL columns or CHECK constraints.
  * Delta's schema overwrite drops that layout, so every refresh of such a view refused, and CREATE OR REPLACE rebuilt
  * it through the redefinition, which refuses a view others read or one in a lakehouse schema (#451). It is now
  * recomputed in place, in a commit that keeps the layout. A key a restatement declares is checked first on the rows
  * it leaves the view, including those a switch of its policy rebuilds. A view whose layout names a column this
  * build's projection lacks is still rebuilt through the redefinition: a refresh of it that the redefinition
  * refuses names that refusal and DROP and CREATE, and a switch of its policy refuses before it writes.
  */
abstract class UnrebuildableReplaceScenarios(slug: String, managedRoot: String => Option[String])
    extends SourceHistoryLossScenarios(slug) {

  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ managedRoot(warehouseDir).map("spark.openivm.managedTablesRoot" -> _)

  private val hash    = "0123456789abcdef0123456789abcdef"
  private val strict  = "INCREMENTAL STRICT"
  private val negated = ("(CAST((sum(x)) AS DECIMAL(30,16)) * -1)", "(sum(x) * CAST(-1 AS DECIMAL(38,0)))")

  private def ident(view: String)  = spark.sessionState.sqlParser.parseTableIdentifier(view)
  private def target(view: String) = DeltaLog.forTable(spark, new Path(meta(view).location)).update().metadata
  private def storedType(view: String, column: String) =
    spark.read.format("delta").load(meta(view).location).schema(column).dataType

  /** The partition columns, clustering columns, NOT NULL columns and CHECK constraints of `view`'s backing table. */
  private def layout(view: String) = {
    val head = DeltaLog.forTable(spark, new Path(meta(view).location)).update()
    (
      head.metadata.partitionColumns,
      ClusteringMetadataDomain.fromSnapshot(head).map(_.clusteringColumns),
      head.metadata.schema.fields.filterNot(_.nullable).map(_.name).toSeq,
      head.metadata.configuration.filter(_._1.startsWith("delta.constraints."))
    )
  }

  /** The Delta table `view`'s backing table is, and its layout. */
  private def table(view: String) = (target(view).id, layout(view))

  /** CREATE, or with `orReplace` the same-SQL restatement, of `view` under `policy` with `props` and `clauses`. */
  private def ddl(
      view: String,
      props: String,
      clauses: String,
      query: String,
      orReplace: Boolean = false,
      policy: String = strict
  ): Unit =
    sql(
      s"CREATE ${if (orReplace) "OR REPLACE " else ""}MATERIALIZED VIEW $view TBLPROPERTIES " +
        s"($props'${MaterializedViewLifecycle.QueryHashKey}'='$hash') ${clauses}REFRESH POLICY $policy AS $query"
    )

  private def recoverStrict(view: String)(restate: => Unit): Unit = {
    val before = state(view)
    intercept[AnalysisException](restate).getMessage should include(RecordedProjection.ErrorClass)
    state(view) shouldBe before
    sql(s"REFRESH MATERIALIZED VIEW $view FULL")
  }

  /** The TBLPROPERTIES entry that declares the unique key `column`. */
  private def declares(column: String) = s"""'${MvColumnContract.UniqueKeyProperty}'='["$column"]', """

  /** Puts `view` in the state an earlier build left when it recorded `earlier` where this build records `current`: its
    * rows at that projection's types in a table with the same layout, and a recorded state that acknowledges every
    * commit to its table.
    */
  private def typedByEarlierBuild(view: String, current: String, earlier: String): Unit = {
    val recorded = meta(view).properties(SparkExpressionPrepass.RestoredInitialLoadProperty)
    recorded should include(current)
    val older        = recorded.replace(current, earlier)
    val publicSchema = spark.table(view).schema
    val location     = meta(view).location
    val kept         = layout(view)
    val head         = DeltaLog.forTable(spark, new Path(location)).update()
    spark
      .sql(older)
      .write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
      .partitionBy(head.metadata.partitionColumns: _*)
      .save(location)
    // An overwrite writes every column nullable and can drop the clustering; the earlier build's table kept both.
    val required   = head.metadata.schema.fields.filterNot(_.nullable).map(_.name).toSet
    val clustering = head.domainMetadata.filter(_.domain == ClusteringMetadataDomain.domainName)
    if (required.nonEmpty || clustering.nonEmpty) {
      val txn = DeltaLog.forTable(spark, new Path(location)).startTransaction(None, None)
      val schema =
        StructType(txn.metadata.schema.fields.map(f => if (required(f.name)) f.copy(nullable = false) else f))
      txn.commit(Seq(txn.metadata.copy(schemaString = schema.json)) ++ clustering, DeltaOperations.ManualUpdate)
    }
    val restored = target(view).configuration
    head.metadata.configuration.collect {
      case (key, check) if key.startsWith("delta.constraints.") && !restored.contains(key) =>
        sql(s"ALTER TABLE delta.`$location` ADD CONSTRAINT ${key.stripPrefix("delta.constraints.")} CHECK ($check)")
    }
    val restated = meta(view).copy(
      lastVersion = backingVersion(view),
      properties = meta(view).properties + (SparkExpressionPrepass.RestoredInitialLoadProperty -> older)
    )
    MvCatalog.upsert(spark, restated)
    RefreshPolicyTransition.publishView(spark, ident(view), restated, publicSchema)
    layout(view) shouldBe kept
    RecordedProjection.rederived(spark, ident(view), meta(view)) should not be empty
  }

  private def seed(src: String): Unit = {
    sql(s"CREATE TABLE $src (id INT, g STRING, k INT, x DECIMAL(20,16), b BIGINT) USING DELTA")
    sql(
      s"INSERT INTO $src VALUES (1, 'a', 1, 1.1234567890123457, 4), (2, 'a', 1, 2.0000000000000001, 5), " +
        "(3, 'b', 2, -7.1234567890123456, 6), (4, 'c', 3, 0.5, 7)"
    )
  }

  /** The policy, recorded projection, backing version and rows of `view`. */
  private def state(view: String) =
    (
      meta(view).refreshPolicy,
      meta(view).properties.get(SparkExpressionPrepass.RestoredInitialLoadProperty),
      backingVersion(view),
      spark.table(view).collect().map(_.toString).sorted.toSeq
    )

  /** After its restatement or refresh `view` holds its definition's rows at Spark's types under `policy`, in the Delta
    * table and layout it `kept`, and refreshes a later change incrementally and exactly.
    */
  private def rebuilt(
      view: String,
      query: String,
      src: String,
      column: String,
      typed: DecimalType,
      kept: Any,
      policy: RefreshPolicy = RefreshPolicy.IncrementalStrict
  ): Unit = {
    meta(view).refreshPolicy shouldBe policy
    table(view) shouldBe kept
    storedType(view, column) shouldBe typed
    assertMvCorrect(view, query)
    sql(s"INSERT INTO $src VALUES (9, 'a', 1, 3.25, 8)")
    refresh(view)._1 shouldBe "incremental_executed"
    assertMvCorrect(view, query)
  }

  it("recomputes in place a retyped view whose table keeps clustering, partitions, NOT NULL columns or a constraint") {
    seed("urt_src")
    val query = "SELECT g, k, COUNT(*) AS n, SUM(x) * -1 AS s FROM urt_src GROUP BY g, k"
    val layouts = Seq(
      ("urt_clustered", "", "CLUSTER BY (g) "),
      ("urt_partitioned", "", "PARTITIONED BY (k) "),
      ("urt_required", s"'${MvColumnContract.Property}'=" + """'["g"]', """, ""),
      ("urt_checked", "", "")
    )
    layouts.foreach { case (view, props, clauses) => ddl(view, props, clauses, query) }
    sql(s"ALTER TABLE delta.`${meta("urt_checked").location}` ADD CONSTRAINT counted CHECK (n > 0)")
    layouts.foreach { case (view, props, clauses) =>
      withClue(s"$view: ") {
        val typed = storedType(view, "s").asInstanceOf[DecimalType]
        typedByEarlierBuild(view, negated._1, negated._2)
        storedType(view, "s") should not be typed
        val kept = table(view)
        recoverStrict(view)(ddl(view, props, clauses, query, orReplace = true))
        rebuilt(view, query, "urt_src", "s", typed, kept)
      }
    }
    layout("urt_clustered")._2 should not be empty
  }

  it("recomputes in place such a view whose source also lost history") {
    seed("urh_src")
    val query = "SELECT g, COUNT(*) AS n, SUM(x) * -1 AS s FROM urh_src GROUP BY g"
    ddl("urh_mv", "", "CLUSTER BY (g) ", query)
    val typed = storedType("urh_mv", "s").asInstanceOf[DecimalType]
    typedByEarlierBuild("urh_mv", negated._1, negated._2)
    sql("INSERT INTO urh_src VALUES (5, 'd', 4, 1.5, 9)")
    sql("DELETE FROM urh_src WHERE id = 2")
    sql("OPTIMIZE urh_src")
    ageCommits("urh_src")
    sql("VACUUM urh_src RETAIN 0 HOURS")
    val kept = table("urh_mv")
    recoverStrict("urh_mv")(ddl("urh_mv", "", "CLUSTER BY (g) ", query, orReplace = true))
    rebuilt("urh_mv", query, "urh_src", "s", typed, kept)
  }

  it("recomputes in place such a view whose only drift is the hidden sum of an AVG of integers") {
    seed("ura_src")
    val query = "SELECT g, COUNT(*) AS n, AVG(b) AS m FROM ura_src GROUP BY g"
    ddl("ura_mv", "", "CLUSTER BY (g) ", query)
    typedByEarlierBuild("ura_mv", "CAST(b AS DOUBLE)", "b")
    storedType("ura_mv", "openivm_sum_m") shouldBe LongType
    spark.table("ura_mv").schema("m").dataType shouldBe DoubleType
    val kept = table("ura_mv")
    recoverStrict("ura_mv")(ddl("ura_mv", "", "CLUSTER BY (g) ", query, orReplace = true))
    meta("ura_mv").refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    table("ura_mv") shouldBe kept
    storedType("ura_mv", "openivm_sum_m") shouldBe DoubleType
    assertMvCorrect("ura_mv", query)
    sql("INSERT INTO ura_src VALUES (9, 'a', 1, 3.25, 8)")
    refresh("ura_mv")._1 shouldBe "incremental_executed"
    assertMvCorrect("ura_mv", query)
  }

  it("recomputes in place such a view another view reads, which then refreshes exactly") {
    seed("urr_src")
    val query = "SELECT g, COUNT(*) AS n, SUM(x) * -1 AS s FROM urr_src GROUP BY g"
    ddl("urr_mv", "", "CLUSTER BY (g) ", query)
    val reader = "SELECT g, n, s FROM urr_mv"
    create("urr_reader", "AUTO", reader)
    val typed = storedType("urr_mv", "s").asInstanceOf[DecimalType]
    typedByEarlierBuild("urr_mv", negated._1, negated._2)
    val kept = table("urr_mv")
    recoverStrict("urr_mv")(ddl("urr_mv", "", "CLUSTER BY (g) ", query, orReplace = true))
    rebuilt("urr_mv", query, "urr_src", "s", typed, kept)
    refresh("urr_reader")
    assertMvCorrect("urr_reader", reader)
  }

  it("recomputes such a view in place on a REFRESH under AUTO, as dbt's CREATE IF NOT EXISTS and REFRESH run") {
    seed("urp_src")
    val query = "SELECT g, k, COUNT(*) AS n, SUM(x) * -1 AS s FROM urp_src GROUP BY g, k"
    val props = s"'${MvColumnContract.Property}'=" + """'["g"]', """
    ddl("urp_mv", props, "PARTITIONED BY (k) ", query, policy = "AUTO")
    sql(s"ALTER TABLE delta.`${meta("urp_mv").location}` ADD CONSTRAINT counted CHECK (n > 0)")
    val reader = "SELECT g, k, s FROM urp_mv"
    create("urp_reader", "AUTO", reader)
    val typed = storedType("urp_mv", "s").asInstanceOf[DecimalType]
    typedByEarlierBuild("urp_mv", negated._1, negated._2)
    val kept = table("urp_mv")
    sql(
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS urp_mv TBLPROPERTIES " +
        s"($props'${MaterializedViewLifecycle.QueryHashKey}'='$hash') PARTITIONED BY (k) REFRESH POLICY AUTO AS $query"
    )
    refresh("urp_mv") shouldBe ("full_refresh_executed" -> RecordedProjection.Reason)
    rebuilt("urp_mv", query, "urp_src", "s", typed, kept, RefreshPolicy.Auto)
    refresh("urp_reader")
    assertMvCorrect("urp_reader", reader)
  }

  it("refuses a REFRESH of such a view under INCREMENTAL STRICT, naming the statement that rebuilds it in place") {
    seed("urs_src")
    val query = "SELECT g, COUNT(*) AS n, SUM(x) * -1 AS s FROM urs_src GROUP BY g"
    ddl("urs_mv", "", "CLUSTER BY (g) ", query)
    val typed = storedType("urs_mv", "s").asInstanceOf[DecimalType]
    typedByEarlierBuild("urs_mv", negated._1, negated._2)
    val kept    = table("urs_mv")
    val before  = state("urs_mv")
    val refused = intercept[AnalysisException](refresh("urs_mv"))
    refused.getMessage should include(RecordedProjection.ErrorClass)
    val remedy = "REFRESH MATERIALIZED VIEW `urs_mv` FULL"
    refused.getMessage should include(remedy)
    state("urs_mv") shouldBe before
    sql(remedy)
    rebuilt("urs_mv", query, "urs_src", "s", typed, kept)
  }

  it("recomputes a view with REFRESH ... FULL, keeping its policy and its table's layout") {
    seed("urw_src")
    val query = "SELECT g, k, COUNT(*) AS n, SUM(x) * -1 AS s FROM urw_src GROUP BY g, k"
    ddl("urw_mv", "", "PARTITIONED BY (k) ", query, policy = "AUTO")
    val kept = table("urw_mv")
    sql("INSERT INTO urw_src VALUES (9, 'a', 1, 3.25, 8)")
    val version = backingVersion("urw_mv")
    sql("REFRESH MATERIALIZED VIEW urw_mv FULL")
    backingVersion("urw_mv") should be > version
    meta("urw_mv").refreshPolicy shouldBe RefreshPolicy.Auto
    table("urw_mv") shouldBe kept
    assertMvCorrect("urw_mv", query)
    sql("INSERT INTO urw_src VALUES (10, 'b', 2, 1.5, 9)")
    refresh("urw_mv")._1 shouldBe "incremental_executed"
    assertMvCorrect("urw_mv", query)
  }

  it("refuses before anything changes a key the restated view's rows would repeat") {
    seed("urk_src")
    val query = "SELECT g, k, COUNT(*) AS n, SUM(x) * -1 AS s FROM urk_src GROUP BY g, k"
    create("urk_mv", "AUTO", query)
    typedByEarlierBuild("urk_mv", negated._1, negated._2)
    sql("INSERT INTO urk_src VALUES (5, 'a', 2, 1.5, 9)")
    val before = state("urk_mv")
    val refused = intercept[AnalysisException](
      ddl("urk_mv", declares("g"), "", query, orReplace = true)
    )
    refused.getMessage should include(MvColumnContract.UniqueKeyViolation)
    refused.getMessage should include("so the key was not declared and the view is unchanged")
    state("urk_mv") shouldBe before
    meta("urk_mv").refreshPolicy shouldBe RefreshPolicy.Auto
  }

  it("declares a key that the rows a switch to or from FULL rebuilds hold, though the rows the view stored repeat it") {
    sql("CREATE TABLE upf_src (alias STRING, team STRING) USING DELTA")
    sql("INSERT INTO upf_src VALUES ('ab', 'red'), ('cy', 'gray'), ('cy', 'pink')")
    // To FULL for an output stored under another name, and from FULL.
    val views = Seq(
      ("upf_to", "INCREMENTAL", "FULL", "SELECT alias AS `Order-Id`, team FROM upf_src", "Order-Id"),
      ("upf_from", "FULL", "INCREMENTAL", "SELECT alias, team FROM upf_src", "alias")
    )
    views.foreach { case (view, created, _, query, _) => ddl(view, "", "", query, policy = created) }
    sql("DELETE FROM upf_src WHERE team = 'pink'")
    forEvery(views) { case (view, _, restated, query, key) =>
      val id = target(view).id
      ddl(view, declares(key), "", query, orReplace = true, policy = restated)
      meta(view).refreshPolicy.sql shouldBe restated
      meta(view).properties.get(MvColumnContract.UniqueKeyProperty) shouldBe Some(s"""["$key"]""")
      target(view).id shouldBe id
      assertMvCorrect(view, query)
    }
  }

  it("refuses before anything changes a key that the rows a policy switch rebuilds would repeat") {
    sql("CREATE TABLE upr_src (alias STRING, team STRING, since DATE) USING DELTA")
    sql(
      "INSERT INTO upr_src VALUES ('ab', 'red', date_sub(current_date(), 3)), " +
        "('cy', 'gray', date_sub(current_date(), 2))"
    )
    val plain = "SELECT alias, team FROM upr_src"
    val views = Seq(
      ("upr_to", "INCREMENTAL", "FULL", plain),
      ("upr_from", "FULL", "INCREMENTAL", plain),
      ("upr_clock", "AUTO", strict, s"$plain WHERE since <= current_date()")
    )
    views.foreach { case (view, created, _, query) => ddl(view, "", "", query, policy = created) }
    // AUTO keeps the clock's view FULL_REFRESH, so INCREMENTAL STRICT would first bind it to a clock.
    meta("upr_clock").refreshType shouldBe RefreshTypeCode.FullRefresh
    sql("INSERT INTO upr_src VALUES ('cy', 'pink', date_sub(current_date(), 1))")
    forEvery(views) { case (view, _, restated, query) =>
      val before = (state(view), meta(view).properties.get(MvColumnContract.UniqueKeyProperty))
      val refused = intercept[AnalysisException](
        ddl(view, declares("alias"), "", query, orReplace = true, policy = restated)
      )
      refused.getMessage should include(MvColumnContract.UniqueKeyViolation)
      (state(view), meta(view).properties.get(MvColumnContract.UniqueKeyProperty)) shouldBe before
    }
  }

  it("rebuilds such a view in place through a switch to FULL and back, keeping its table's layout") {
    seed("urf_src")
    val query    = "SELECT g, k, COUNT(*) AS n, SUM(x) * -1 AS s FROM urf_src GROUP BY g, k"
    val average  = "SELECT g, COUNT(*) AS n, AVG(b) AS m FROM urf_src GROUP BY g"
    val required = s"'${MvColumnContract.Property}'=" + """'["g"]', """
    val averaged = ("CAST(b AS DOUBLE)", "b")
    // Each view's properties and clauses, definition, the drifted column and projection, and the policy it returns to.
    val views = Seq(
      ("urf_clustered", "", "CLUSTER BY (g) ", query, "s", negated, strict),
      ("urf_partitioned", "", "PARTITIONED BY (k) ", query, "s", negated, strict),
      ("urf_required", required, "", query, "s", negated, "AUTO"),
      ("urf_checked", "", "", query, "s", negated, "AUTO"),
      ("urf_averaged", "", "CLUSTER BY (g) ", average, "openivm_sum_m", averaged, strict)
    )
    views.foreach { case (view, props, clauses, definition, _, _, policy) =>
      ddl(view, props, clauses, definition, policy = policy)
    }
    sql(s"ALTER TABLE delta.`${meta("urf_checked").location}` ADD CONSTRAINT counted CHECK (n > 0)")
    views.foreach { case (view, _, _, definition, column, (current, earlier), policy) =>
      withClue(s"$view: ") {
        val typed = storedType(view, column)
        typedByEarlierBuild(view, current, earlier)
        storedType(view, column) should not be typed
        val kept = table(view)
        sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY FULL")
        meta(view).refreshPolicy shouldBe RefreshPolicy.Full
        table(view) shouldBe kept
        assertMvCorrect(view, definition)
        sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY $policy")
        table(view) shouldBe kept
        storedType(view, column) shouldBe typed
        assertMvCorrect(view, definition)
      }
    }
    sql("INSERT INTO urf_src VALUES (9, 'a', 1, 3.25, 8)")
    views.foreach { case (view, _, _, definition, _, _, _) =>
      withClue(s"$view: ") {
        refresh(view)._1 shouldBe "incremental_executed"
        assertMvCorrect(view, definition)
      }
    }
  }

  it("reports such a view that every refresh refuses as needing its lifecycle, and eligible once rebuilt") {
    seed("ure_src")
    val query = "SELECT g, COUNT(*) AS n, SUM(x) * -1 AS s FROM ure_src GROUP BY g"
    def eligibility(view: String) = {
      val row = sql(s"SHOW OPENIVM REFRESH ELIGIBILITY $view EXPECT QUERY HASH '$hash'").head()
      (row.getString(0), Option(row.getString(4)))
    }
    ddl("ure_strict", "", "CLUSTER BY (g) ", query)
    ddl("ure_auto", "", "CLUSTER BY (g) ", query, policy = "AUTO")
    Seq("ure_strict", "ure_auto").foreach(view => typedByEarlierBuild(view, negated._1, negated._2))
    eligibility("ure_strict") shouldBe ("lifecycle_required" -> Some(RecordedProjection.Reason))
    eligibility("ure_auto") shouldBe ("eligible"             -> None)
    refresh("ure_auto") shouldBe ("full_refresh_executed"    -> RecordedProjection.Reason)
    val kept = table("ure_strict")
    recoverStrict("ure_strict")(ddl("ure_strict", "", "CLUSTER BY (g) ", query, orReplace = true))
    eligibility("ure_strict") shouldBe ("eligible" -> None)
    table("ure_strict") shouldBe kept
    sql("INSERT INTO ure_src VALUES (9, 'a', 1, 3.25, 8)")
    Seq("ure_strict", "ure_auto").foreach { view =>
      refresh(view)._1 shouldBe "incremental_executed"
      assertMvCorrect(view, query)
    }
  }
  it("refuses, before anything changes, such a view whose layout names a column this build's projection lacks") {
    seed("urx_src")
    val query = "SELECT g, COUNT(*) AS n, SUM(x) * -1 AS s FROM urx_src GROUP BY g"
    ddl("urx_mv", "", "CLUSTER BY (g) ", query)
    create("urx_reader", "AUTO", "SELECT g, n, s FROM urx_mv")
    // The earlier build also stored a column that this build's projection does not write, and a constraint names it.
    typedByEarlierBuild("urx_mv", negated._1, s"${negated._2} AS openivm_legacy, ${negated._2}")
    target("urx_mv").schema.fieldNames should contain("openivm_legacy")
    sql(s"ALTER TABLE delta.`${meta("urx_mv").location}` ADD CONSTRAINT legacy CHECK (openivm_legacy IS NOT NULL)")
    acknowledgeTarget("urx_mv")
    val before    = state("urx_mv")
    val lakehouse = managedRoot(warehouseDir).nonEmpty
    val refusing =
      if (lakehouse) "spark.openivm.managedTablesRoot is set"
      else "other materialized views or streaming tables read it"
    intercept[Exception](ddl("urx_mv", "", "CLUSTER BY (g) ", query, orReplace = true)).getMessage should include(
      refusing
    )
    state("urx_mv") shouldBe before
    val stuck = intercept[Exception](refresh("urx_mv")).getMessage
    stuck should include(s"CREATE OR REPLACE refuses it, as $refusing")
    stuck should include("which also drops the views and streaming tables that read it")
    stuck should not include "Restate it with CREATE OR REPLACE"
    state("urx_mv") shouldBe before
    if (!lakehouse) {
      val root = "spark.openivm.managedTablesRoot"
      spark.conf.set(root, s"$warehouseDir/Tables")
      try
        RefreshPolicyTransition.redefinitionRecovery(spark, "`urx_mv`", meta("urx_mv")) should include(
          "CREATE OR REPLACE refuses it, as spark.openivm.managedTablesRoot is set"
        )
      finally spark.conf.unset(root)
    }
    val eligibility = sql(s"SHOW OPENIVM REFRESH ELIGIBILITY urx_mv EXPECT QUERY HASH '$hash'").head()
    (eligibility.getString(0), eligibility.getString(4)) shouldBe ("lifecycle_required" -> RecordedProjection.Reason)
    val switched = intercept[AnalysisException](sql("ALTER MATERIALIZED VIEW urx_mv SET REFRESH POLICY FULL"))
    switched.getMessage should include(RecordedProjection.ErrorClass)
    switched.getMessage should include("`openivm_legacy`")
    state("urx_mv") shouldBe before
  }
}

class UnrebuildableReplaceCdfSpec extends UnrebuildableReplaceScenarios("unrebuildable-replace", _ => None)

/** The same views in a lakehouse schema, whose tables' locations a managed root decides (#451). */
class UnrebuildableReplaceLakehouseCdfSpec
    extends UnrebuildableReplaceScenarios("unrebuildable-replace-lakehouse", dir => Some(s"file:$dir/Tables"))
