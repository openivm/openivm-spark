package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.Row
import org.apache.spark.sql.connector.catalog.TableCatalog
import org.openivm.spark.common.{
  DeltaTableVersion,
  FeatureGate,
  LakehouseNamespaceCatalog,
  MvCatalog,
  StatementRelations,
  StatementSnapshots
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A Fabric lakehouse reports a relation under an internal database, and refuses a direct lookup by the schema's own
  * name. A refresh in `dbo` still looks for commits about as often as one in `default`.
  */
class FabricLogListingCdfSpec extends IvmParitySpecBase("fabric-log-listing") with CdfMode {

  private def tables = new File(warehouseDir, "Tables").toURI.toString.stripSuffix("/")

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.LookupCacheEnabledKey    -> "false",
    "spark.openivm.managedTablesRoot"    -> tables,
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString
  ) ++ DeltaLogListings.SparkConf + (s"spark.sql.catalog.$lakehouse" -> classOf[LakehouseNamespaceCatalog].getName)

  private def lakehouse = "fll_lakehouse"

  private lazy val schema: String = FabricLakehouseCatalog.schema(spark, "dbo", Some(tables))

  private def listings(body: => Unit): Map[String, Int] =
    DeltaLogListings.counted(body)._2.filter(_._1.startsWith("fll_"))

  /** The listings of a refresh with changes in every input, and of one with nothing to do. */
  private def refreshes(db: String): Seq[Map[String, Int]] = {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE TABLE $db.fll_fact USING DELTA AS SELECT id, id % 5 AS k FROM range(20)")
    sql(s"CREATE TABLE $db.fll_dim USING DELTA AS SELECT id AS k, id * 10 AS v FROM range(4)")
    sql(s"CREATE MATERIALIZED VIEW $db.fll_stored $policy AS SELECT k, v FROM $db.fll_dim")
    sql(s"CREATE MATERIALIZED VIEW $db.fll_viewed $policy AS SELECT k, v AS Value FROM $db.fll_dim")
    val query =
      s"""SELECT f.id, f.k, s.v AS stored, v.Value AS viewed FROM $db.fll_fact AS f
         |LEFT JOIN $db.fll_stored AS s ON f.k = s.k
         |LEFT JOIN $db.fll_viewed AS v ON f.k = v.k""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $db.fll_star $policy AS $query")
    sql(s"INSERT INTO $db.fll_fact VALUES (100, 1)")
    sql(s"INSERT INTO $db.fll_dim VALUES (4, 40)")
    Seq("stored", "viewed").foreach(view => sql(s"REFRESH MATERIALIZED VIEW $db.fll_$view"))
    val counts = Seq.fill(2)(listings(sql(s"REFRESH MATERIALIZED VIEW $db.fll_star")))
    assertMvCorrect(s"$db.fll_star", query)
    counts
  }

  it("looks for commits about as often in a lakehouse schema as in a plain one") {
    schema
    val plain = refreshes("default")
    refreshes("dbo").zip(plain).foreach { case (fabric, expected) =>
      info(s"$fabric, plain $expected")
      withClue(s"$fabric, plain $expected: ") {
        // At most two more looks at each of the two upstream views match its stored name with its entry.
        fabric.values.sum should be <= expected.values.sum + 4
      }
    }
  }

  it("resolves a lakehouse name again only after a change of what it names") {
    schema
    sql("CREATE TABLE dbo.fll_a USING DELTA AS SELECT id FROM range(3)")
    sql("CREATE TABLE dbo.fll_b USING DELTA AS SELECT id + 50 AS id FROM range(4)")
    sql("CREATE VIEW dbo.fll_v AS SELECT id FROM dbo.fll_a")
    val names = Seq("dbo.fll_a", "dbo.fll_v")
    def path(name: String) =
      DeltaTableVersion.deltaLogFromPlan(StatementRelations.analysis(spark, name)).get.dataPath.getName

    StatementSnapshots {
      def follows(change: String)(make: => Unit): Unit = withClue(s"$change: ") {
        names.foreach(StatementRelations.table(spark, _))
        listings(names.foreach(path)) shouldBe empty
        make
        names.foreach { name =>
          StatementRelations.table(spark, name).collect().toSet shouldBe spark.table(name).collect().toSet
        }
      }
      follows("a foreign commit")(sql("INSERT INTO dbo.fll_a VALUES (10)"))
      follows("ALTER")(sql("ALTER TABLE dbo.fll_a ADD COLUMNS (note STRING)"))
      follows("another table of the name") {
        sql("DROP TABLE dbo.fll_a")
        sql("CREATE TABLE dbo.fll_a USING DELTA AS SELECT id + 7 AS id FROM range(2)")
      }
      follows("another view of the name")(sql("CREATE OR REPLACE VIEW dbo.fll_v AS SELECT id FROM dbo.fll_b"))
      names.map(path) shouldBe Seq("fll_a", "fll_b")

      sql("DROP TABLE dbo.fll_a")
      sql("CREATE VIEW dbo.fll_a AS SELECT id FROM dbo.fll_b")
      path("dbo.fll_a") shouldBe "fll_b"
      DeltaTableVersion.registeredDeltaLogOption(spark, "dbo.fll_a") shouldBe None
      StatementRelations.table(spark, "dbo.fll_a").collect().toSet shouldBe (50L to 53L).map(Row(_)).toSet

      sql("DROP VIEW dbo.fll_a")
      DeltaTableVersion.deltaLogOption(spark, "dbo.fll_a") shouldBe None
    }
  }

  it("keeps a name spelled with its lakehouse until its entry changes") {
    schema
    sql("CREATE TABLE dbo.fll_c USING DELTA AS SELECT id FROM range(3)")
    LakehouseNamespaceCatalog.session =
      spark.sessionState.catalogManager.catalog("spark_catalog").asInstanceOf[TableCatalog]
    val name = "fll_prod.dbo.fll_c"
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.defaultCatalog" -> lakehouse)) {
      StatementSnapshots {
        StatementRelations.table(spark, name).count() shouldBe 3
        listings {
          DeltaTableVersion.deltaLogOption(spark, name).get.dataPath.getName shouldBe "fll_c"
          MvCatalog.relationExists(spark, name) shouldBe true
        } shouldBe empty
        sql("ALTER TABLE spark_catalog.dbo.fll_c ADD COLUMNS (note STRING)")
        StatementRelations.table(spark, name).columns shouldBe Array("id", "note")
        sql("DROP TABLE spark_catalog.dbo.fll_c")
        StatementRelations.registered(spark, Seq(name)) shouldBe empty
        MvCatalog.relationExists(spark, name) shouldBe false
      }
    }
  }
}
