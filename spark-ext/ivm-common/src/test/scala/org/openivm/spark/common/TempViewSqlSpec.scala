package org.openivm.spark.common

import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.connector.catalog.{Identifier, Table, TableCatalog, TableChange}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.util.UUID

/** Default catalog that resolves `lakehouse.schema.table` into the session catalog's
  * `schema.table` while reporting the session catalog name, like a schema-enabled lakehouse.
  */
class LakehouseNamespaceCatalog extends TableCatalog {
  private def session: TableCatalog = LakehouseNamespaceCatalog.session
  private def local(ident: Identifier): Identifier =
    if (ident.namespace().length == 2) Identifier.of(ident.namespace().takeRight(1), ident.name()) else ident

  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = ()
  override def name(): String                                                    = "spark_catalog"
  override def listTables(namespace: Array[String]): Array[Identifier] = session.listTables(namespace.takeRight(1))
  override def loadTable(ident: Identifier): Table                     = session.loadTable(local(ident))
  override def loadTable(ident: Identifier, version: String): Table    = session.loadTable(local(ident), version)
  override def loadTable(ident: Identifier, timestamp: Long): Table    = session.loadTable(local(ident), timestamp)
  override def alterTable(ident: Identifier, changes: TableChange*): Table =
    session.alterTable(local(ident), changes: _*)
  override def createTable(
      ident: Identifier,
      schema: StructType,
      partitions: Array[Transform],
      properties: java.util.Map[String, String]
  ): Table = throw new UnsupportedOperationException("create tables through spark_catalog")
  override def dropTable(ident: Identifier): Boolean = session.dropTable(local(ident))
  override def renameTable(oldIdent: Identifier, newIdent: Identifier): Unit =
    session.renameTable(local(oldIdent), local(newIdent))
}

object LakehouseNamespaceCatalog {
  @volatile var session: TableCatalog = _
}

class TempViewSqlSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {
  private val lakehouse           = "tvsql_lakehouse"
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    val warehouse = new File(s"target/test-warehouse-tvsql-${UUID.randomUUID().toString.take(8)}")
    spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("openivm-spark-TempViewSqlSpec")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config(s"spark.sql.catalog.$lakehouse", classOf[LakehouseNamespaceCatalog].getName)
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .getOrCreate()
    LakehouseNamespaceCatalog.session =
      spark.sessionState.catalogManager.catalog("spark_catalog").asInstanceOf[TableCatalog]
    spark.sql("CREATE SCHEMA IF NOT EXISTS spark_catalog.tvsql_sch")
    spark.conf.set("spark.sql.defaultCatalog", lakehouse)
  }

  override def afterAll(): Unit =
    try if (spark != null) spark.stop()
    finally super.afterAll()

  private def assertRows(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  describe("TempViewSql") {
    it("removes a private name without removing or rebuilding shared cache entries") {
      val rows      = spark.range(3).toDF("id").cache()
      val dependent = rows.where("id > 0").cache()
      def cached(data: DataFrame) =
        spark.sessionState.executePlan(data.queryExecution.normalized).withCachedData.collectFirst {
          case relation: InMemoryRelation => relation.cacheBuilder
        }
      val held = Seq(rows, dependent).map(data => data -> cached(data).get)
      rows.createOrReplaceTempView("tvsql_private")
      try {
        TempViewSql.dropPrivateView(spark, "tvsql_private") shouldBe true
        spark.sessionState.catalog.getTempView("tvsql_private") shouldBe None
        held.count { case (data, _) => cached(data).isEmpty } shouldBe 0
        held.count { case (data, entry) =>
          cached(data).exists(current => !(current eq entry))
        } shouldBe 0
        assertRows(dependent, spark.sql("SELECT * FROM VALUES (1L), (2L) AS t(id)"))
      } finally {
        dependent.unpersist()
        rows.unpersist()
        spark.sessionState.catalog.dropTempView("tvsql_private")
      }
    }

    it("disables Fabric low shuffle during a generated MERGE and restores the session setting") {
      val table = "spark_catalog.tvsql_sch.tvsql_merge"
      val key   = "spark.microsoft.delta.merge.lowShuffle.enabled"
      spark.sql(s"CREATE TABLE $table (id INT, setting STRING) USING delta")
      spark.sql(s"INSERT INTO $table VALUES (1, 'before')")
      spark.udf.register(
        "tvsql_merge_setting",
        () => org.apache.spark.sql.internal.SQLConf.get.getConfString(key, "missing")
      )
      def merge(target: String): Unit =
        TempViewSql
          .execute(
            spark,
            s"MERGE INTO $target t USING (SELECT 1 AS id) s ON t.id = s.id " +
              "WHEN MATCHED THEN UPDATE SET setting = tvsql_merge_setting()"
          )
          .collect()
      spark.conf.set(key, "true")
      try {
        merge(table)
        spark.conf.get(key) shouldBe "true"
        spark.table(table).select("setting").head().getString(0) shouldBe "false"
        spark.conf.unset(key)
        intercept[AnalysisException](merge("spark_catalog.tvsql_sch.tvsql_missing_merge"))
        spark.conf.getOption(key) shouldBe None
      } finally spark.conf.unset(key)
    }

    it("runs a non-finite SUM repair whose temp view reads lakehouse.schema.table relations") {
      spark.sql("CREATE TABLE spark_catalog.tvsql_sch.tvsql_mv (region STRING, total DOUBLE) USING delta")
      spark.sql("CREATE TABLE spark_catalog.tvsql_sch.tvsql_sales (region STRING, amount DOUBLE) USING delta")
      spark.sql("INSERT INTO spark_catalog.tvsql_sch.tvsql_mv VALUES ('east', double('NaN')), ('west', 4.0D)")
      spark.sql(
        "INSERT INTO spark_catalog.tvsql_sch.tvsql_sales VALUES ('east', 1.0D), ('east', 2.0D), ('west', 5.0D)"
      )
      val compiled =
        """MERGE INTO openivm_data_tvsql_mv AS target USING (
          |  WITH openivm_repair_scope AS (
          |    SELECT region FROM openivm_data_tvsql_mv WHERE isnan(total)
          |  ), scan AS (
          |    SELECT s.region, s.amount FROM `memory`.`main`.`tvsql_sales` s
          |    WHERE EXISTS (SELECT 1 FROM openivm_repair_scope r WHERE r.region = s.region)
          |  )
          |  SELECT region, sum(amount) AS total FROM scan GROUP BY region
          |) AS repaired ON target.region <=> repaired.region
          |WHEN MATCHED THEN UPDATE SET total = repaired.total;""".stripMargin
      val statements = SparkRefreshRewriter
        .rewrite(
          compiled,
          TableIdentifier("tvsql_mv", Some("tvsql_sch"), Some("tvsql_lake")),
          "file:/tmp/tvsql_mv",
          "tvsql_mv",
          Map.empty,
          "file:/tmp/tvsql_mv_delta",
          sourceQualifiedNames = Map("tvsql_sales" -> "tvsql_lake.tvsql_sch.tvsql_sales")
        )
        .statements
      statements should have size 3
      statements.head should include("FROM `tvsql_lake`.`tvsql_sch`.`tvsql_mv` WHERE isnan(total)")
      val mv = "tvsql_lake.tvsql_sch.tvsql_mv"
      spark.table(mv).count() shouldBe 2L

      spark.sql(statements.head)
      intercept[AnalysisException](spark.sql(statements(1))).getMessage should include(
        "REQUIRES_SINGLE_PART_NAMESPACE"
      )
      spark.sql(statements(2))

      statements.foreach(TempViewSql.execute(spark, _))
      assertRows(spark.table(mv), spark.sql("SELECT * FROM VALUES ('east', 3.0D), ('west', 4.0D) AS t(region, total)"))
    }

    it("registers a source-version bag diff over a lakehouse.schema.table source") {
      spark.sql("CREATE TABLE spark_catalog.tvsql_sch.tvsql_events (id INT, v STRING) USING delta")
      spark.sql("INSERT INTO spark_catalog.tvsql_sch.tvsql_events VALUES (1, 'a'), (2, 'b')")
      spark.sql("DELETE FROM spark_catalog.tvsql_sch.tvsql_events WHERE id = 1")
      spark.sql("INSERT INTO spark_catalog.tvsql_sch.tvsql_events VALUES (3, 'c')")
      val source = "tvsql_lake.tvsql_sch.tvsql_events"
      val batch  = SourceVersionChangeBatch(source, 1L, 3L)
      val schema = spark.table(source).schema
      val view   = StagingDeltaView.deltaViewName(source)

      spark.sql(SourceVersionDelta.buildBagDiffSql(batch, schema))
      intercept[AnalysisException](spark.table(view)).getMessage should include("REQUIRES_SINGLE_PART_NAMESPACE")

      SourceVersionDelta.registerSourceDeltaView(spark, batch, schema)
      assertRows(
        spark.table(view).select("id", "v", "openivm_multiplicity"),
        spark.sql("SELECT * FROM VALUES (1, 'a', -1), (3, 'c', 1) AS t(id, v, m)")
      )
    }

    it("detects quoted three-part names, honouring escaped backticks") {
      Seq(
        "SELECT * FROM `lake`.`dbo`.`t`"            -> true,
        "SELECT `x` FROM `la``ke` . `dbo` .\n`t```" -> true,
        "SELECT `c` FROM `t`"                       -> false,
        "SELECT `t`.`c` FROM `d``bo`.`t``x`"        -> false
      ).foreach { case (sql, expected) => withClue(sql)(TempViewSql.referencesThreePartName(sql) shouldBe expected) }
    }
  }
}
