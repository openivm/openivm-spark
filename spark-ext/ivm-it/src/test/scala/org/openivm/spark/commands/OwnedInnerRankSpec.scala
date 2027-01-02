package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{ChangeWatermark, DeltaSourcePolicy, FeatureGate, MvCatalog, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class OwnedInnerRankSpec extends IvmParitySpecBase("owned-inner-rank") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ Map(
      FeatureGate.ProfileRefreshKey        -> "true",
      FeatureGate.StateSyncAsyncEnabledKey -> "false"
    )

  it("keeps computed partition keys, exact order and hidden NULL winners behind the rank filter") {
    sql(
      "CREATE TABLE oirs_raw (id STRING, stamp BIGINT NOT NULL, deleted BOOLEAN, payload INT) " +
        "USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    sql("""INSERT INTO oirs_raw VALUES (' A/ ',1,false,1),('a',2,NULL,2),
        |('b',1,false,3),(' B ',1,NULL,4),('c',2,true,5),('c',1,false,6),
        |('d',1,false,8),('d',1,false,7)""".stripMargin)
    sql("CREATE MATERIALIZED VIEW oirs_source REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM oirs_raw")
    val query = """WITH admissible AS (SELECT * FROM oirs_source WHERE id IS NOT NULL)
                  |SELECT id, payload
                  |FROM (
                  |  SELECT t.id, t.payload, t.deleted AS hidden, length(t.id) AS transport,
                  |    ROW_NUMBER() OVER (
                  |      PARTITION BY NULLIF(regexp_replace(lower(trim(t.id)), '/+$', ''), '')
                  |      ORDER BY t.stamp DESC, t.deleted DESC, t.payload ASC, t.id ASC
                  |    ) AS rn
                  |  FROM admissible AS t
                  |  WHERE t.payload IS NOT NULL
                  |)
                  |WHERE rn = 1 AND NOT hidden""".stripMargin
    val analyzed               = sql(query).queryExecution.analyzed
    val (names, schemas, _, _) = MvCommandHelper.collectSourceSchemas(analyzed)
    val cut                    = CdfCreateSnapshots.capture(spark, names, schemas, Nil, analyzed)
    val expected               = cut.initialRows(spark, analyzed)
    val split     = OwnedInnerRank.analyze(spark, query, analyzed, cut).getOrElse(fail("Rank winner preflight refused"))
    val childName = TableIdentifier("oirs_child__ivm_data")
    val hash      = "46c20ac0c3c4e9f5f24834f71e11529d"
    split.admitsOuter(spark, childName) shouldBe true
    spark.sessionState.catalog.tableExists(childName) shouldBe false
    sql("INSERT INTO oirs_raw VALUES ('a',3,false,9)")
    refreshMv("oirs_source")
    CreateMaterializedViewCommand(
      childName,
      spark.sessionState.sqlParser.parsePlan(split.innerSql),
      split.childProperties + (MaterializedViewLifecycle.QueryHashKey -> hash),
      ifNotExists = false,
      provider = None,
      originalQueryText = split.innerSql,
      refreshPolicy = RefreshPolicy.IncrementalStrict,
      inputDefaults = false,
      ownedInputCut = Some(cut)
    ).run(spark)
    val meta = MvCatalog.lookup(spark, childName).get
    meta.properties should contain key DeltaSourcePolicy.Property
    meta.changeWatermarks shouldBe cut.versions.map { case (name, version) =>
      name -> ChangeWatermark.DeltaVersion(version)
    }
    val child = spark.table(childName.table)
    child.columns should not contain "transport"
    val actual = split.bind(spark, child)
    actual.queryExecution.analyzed.output shouldBe analyzed.output
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
    val rendered = sql(split.outerSql(childName))
    rendered.schema shouldBe expected.schema
    rendered.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(rendered).count() shouldBe 0L
    child
      .where("hidden IS NULL")
      .select("payload")
      .as[Int](org.apache.spark.sql.Encoders.scalaInt)
      .collect()
      .toSeq shouldBe Seq(2)
    child
      .where("hidden")
      .select("payload")
      .as[Int](org.apache.spark.sql.Encoders.scalaInt)
      .collect()
      .toSeq shouldBe Seq(5)
    val disjunction = query.replace("rn = 1 AND", "rn = 1 OR")
    OwnedInnerRank.analyze(spark, disjunction, sql(disjunction).queryExecution.analyzed, cut) shouldBe empty

    val receipt  = sql(s"REFRESH MATERIALIZED VIEW ${childName.table} EXPECT QUERY HASH '$hash' IF EXISTS").head()
    val evidence = new ObjectMapper().readTree(RefreshEvidence.evidence(spark, childName.table, receipt.getString(4)))
    evidence.path("append_state").path("shape").asText() shouldBe "ranked"
    val later   = sql(split.outerSql(childName))
    val current = sql(query)
    later.exceptAll(current).count() shouldBe 0L
    current.exceptAll(later).count() shouldBe 0L
  }
}
