package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.types.{DecimalType, DoubleType, LongType, StructType}
import org.openivm.spark.common.{MvCatalog, RefreshPolicy, RefreshTypeCode}
import org.openivm.spark.compiler.SparkExpressionPrepass
import org.scalatest.Inspectors.forEvery

/** A same-SQL CREATE OR REPLACE of a view whose recorded projection an earlier build left apart from this build's, and
  * whose backing table keeps partition columns, clustering, NOT NULL columns or CHECK constraints, which keep a refresh
  * from changing its column types. It switched such a view to AUTO for an in-place recompute that then refused, leaving
  * the policy changed and naming the statement that had just failed. It now rebuilds the view through the
  * redefinition, decided before anything changes. A key a restatement declares is checked first on the rows it leaves
  * the view, including those a switch of its policy rebuilds. A refresh of such a view that the redefinition refuses
  * names that refusal and DROP and CREATE, where it named the refused redefinition (#451).
  */
class UnrebuildableReplaceCdfSpec extends SourceHistoryLossScenarios("unrebuildable-replace") {

  private val hash    = "0123456789abcdef0123456789abcdef"
  private val strict  = "INCREMENTAL STRICT"
  private val negated = ("(CAST((sum(x)) AS DECIMAL(30,16)) * -1)", "(sum(x) * CAST(-1 AS DECIMAL(38,0)))")

  private def ident(view: String)  = spark.sessionState.sqlParser.parseTableIdentifier(view)
  private def target(view: String) = DeltaLog.forTable(spark, new Path(meta(view).location)).update().metadata
  private def storedType(view: String, column: String) =
    spark.read.format("delta").load(meta(view).location).schema(column).dataType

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

  /** The TBLPROPERTIES entry that declares the unique key `column`. */
  private def declares(column: String) = s"""'${MvColumnContract.UniqueKeyProperty}'='["$column"]', """

  /** Puts `view` in the state an earlier build left when it recorded `earlier` where this build records `current`: its
    * rows at that projection's types in the same partitions, with the same NOT NULL columns and CHECK constraints, and
    * a recorded state that acknowledges every commit to its table.
    */
  private def typedByEarlierBuild(view: String, current: String, earlier: String, inPlace: Boolean = false): Unit = {
    val recorded = meta(view).properties(SparkExpressionPrepass.RestoredInitialLoadProperty)
    recorded should include(current)
    val older        = recorded.replace(current, earlier)
    val publicSchema = spark.table(view).schema
    val location     = meta(view).location
    val layout       = target(view)
    spark
      .sql(older)
      .write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
      .partitionBy(layout.partitionColumns: _*)
      .save(location)
    // An overwrite writes every column nullable; the earlier build's table kept its NOT NULL columns.
    val required = layout.schema.fields.filterNot(_.nullable).map(_.name).toSet
    if (required.nonEmpty) {
      val txn = DeltaLog.forTable(spark, new Path(location)).startTransaction(None, None)
      val schema =
        StructType(txn.metadata.schema.fields.map(f => if (required(f.name)) f.copy(nullable = false) else f))
      txn.commit(Seq(txn.metadata.copy(schemaString = schema.json)), DeltaOperations.ManualUpdate)
    }
    val kept = target(view).configuration
    layout.configuration.collect {
      case (key, check) if key.startsWith("delta.constraints.") && !kept.contains(key) =>
        sql(s"ALTER TABLE delta.`$location` ADD CONSTRAINT ${key.stripPrefix("delta.constraints.")} CHECK ($check)")
    }
    val restated = meta(view).copy(
      lastVersion = backingVersion(view),
      properties = meta(view).properties + (SparkExpressionPrepass.RestoredInitialLoadProperty -> older)
    )
    MvCatalog.upsert(spark, restated)
    RefreshPolicyTransition.publishView(spark, ident(view), restated, publicSchema)
    RecordedProjection.rebuildsInPlace(spark, meta(view)) shouldBe inPlace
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

  /** After its restatement `view` holds its definition's rows at Spark's types under INCREMENTAL STRICT, and refreshes
    * a later change incrementally and exactly.
    */
  private def rebuilt(view: String, query: String, src: String, column: String, typed: DecimalType): Unit = {
    meta(view).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    storedType(view, column) shouldBe typed
    assertMvCorrect(view, query)
    sql(s"INSERT INTO $src VALUES (9, 'a', 1, 3.25, 8)")
    refresh(view)._1 shouldBe "incremental_executed"
    assertMvCorrect(view, query)
  }

  it("rebuilds through the redefinition a retyped view whose clustering, partitions or constraints stop a retype") {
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
        ddl(view, props, clauses, query, orReplace = true)
        rebuilt(view, query, "urt_src", "s", typed)
      }
    }
  }

  it("rebuilds such a view whose source also lost history, without switching its policy first") {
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
    ddl("urh_mv", "", "CLUSTER BY (g) ", query, orReplace = true)
    rebuilt("urh_mv", query, "urh_src", "s", typed)
  }

  it("rebuilds such a view whose only drift is the hidden sum of an AVG of integers") {
    seed("ura_src")
    val query = "SELECT g, COUNT(*) AS n, AVG(b) AS m FROM ura_src GROUP BY g"
    ddl("ura_mv", "", "CLUSTER BY (g) ", query)
    typedByEarlierBuild("ura_mv", "CAST(b AS DOUBLE)", "b")
    storedType("ura_mv", "openivm_sum_m") shouldBe LongType
    spark.table("ura_mv").schema("m").dataType shouldBe DoubleType
    ddl("ura_mv", "", "CLUSTER BY (g) ", query, orReplace = true)
    meta("ura_mv").refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    storedType("ura_mv", "openivm_sum_m") shouldBe DoubleType
    assertMvCorrect("ura_mv", query)
    sql("INSERT INTO ura_src VALUES (9, 'a', 1, 3.25, 8)")
    refresh("ura_mv")._1 shouldBe "incremental_executed"
    assertMvCorrect("ura_mv", query)
  }

  it("refuses, before anything changes, to rebuild such a view another view reads") {
    seed("urr_src")
    val query = "SELECT g, COUNT(*) AS n, SUM(x) * -1 AS s FROM urr_src GROUP BY g"
    ddl("urr_mv", "", "CLUSTER BY (g) ", query)
    create("urr_reader", "AUTO", "SELECT g, n FROM urr_mv")
    typedByEarlierBuild("urr_mv", negated._1, negated._2)
    val before  = state("urr_mv")
    val refused = intercept[Exception](ddl("urr_mv", "", "CLUSTER BY (g) ", query, orReplace = true))
    refused.getMessage should include("other materialized views or streaming tables read it")
    state("urr_mv") shouldBe before
    val stuck = intercept[Exception](refresh("urr_mv")).getMessage
    stuck should include("CREATE OR REPLACE refuses it, as other materialized views or streaming tables read it")
    stuck should include("which also drops the views and streaming tables that read it")
    stuck should not include "Restate it with CREATE OR REPLACE"
    state("urr_mv") shouldBe before
    val root = "spark.openivm.managedTablesRoot"
    spark.conf.set(root, s"$warehouseDir/Tables")
    try
      RefreshPolicyTransition.redefinitionRecovery(spark, "`urr_mv`", meta("urr_mv")) should include(
        "CREATE OR REPLACE refuses it, as spark.openivm.managedTablesRoot is set"
      )
    finally spark.conf.unset(root)
  }

  it("refuses before anything changes a key the restated view's rows would repeat") {
    seed("urk_src")
    val query = "SELECT g, k, COUNT(*) AS n, SUM(x) * -1 AS s FROM urk_src GROUP BY g, k"
    create("urk_mv", "AUTO", query)
    typedByEarlierBuild("urk_mv", negated._1, negated._2, inPlace = true)
    sql("INSERT INTO urk_src VALUES (5, 'a', 2, 1.5, 9)")
    val before = state("urk_mv")
    val refused = intercept[org.apache.spark.sql.AnalysisException](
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
      val refused = intercept[org.apache.spark.sql.AnalysisException](
        ddl(view, declares("alias"), "", query, orReplace = true, policy = restated)
      )
      refused.getMessage should include(MvColumnContract.UniqueKeyViolation)
      (state(view), meta(view).properties.get(MvColumnContract.UniqueKeyProperty)) shouldBe before
    }
  }
}
