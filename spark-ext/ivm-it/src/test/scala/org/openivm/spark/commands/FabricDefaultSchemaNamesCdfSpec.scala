package org.openivm.spark.commands

import java.io.File
import java.util.Locale

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Fabric (#91). A lakehouse keeps every table of schema `dbo` in `Tables/dbo` under its name, whatever LOCATION a
  * statement gives, and its notebooks run in the schema's internal database. A notebook that omits the schema names a
  * view and its input by bare names, while other statements spell `dbo`. CREATE, REFRESH and DROP by either name must
  * act on the one view kept in `Tables/dbo`, and DROP must remove its files as well as its registration.
  */
class FabricDefaultSchemaNamesCdfSpec extends IvmParitySpecBase("fabric-default-schema-names") with CdfMode {

  private def tables = s"$warehouseDir/Tables"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.openivm.managedTablesRoot"    -> tables
  )

  private lazy val internal = FabricLakehouseCatalog.schema(spark, "dbo", Some(tables))

  /** Runs `body` the way a lakehouse notebook does: in the internal database of its default schema. */
  private def notebook[A](body: => A): A = {
    spark.catalog.setCurrentDatabase(internal)
    try body
    finally spark.catalog.setCurrentDatabase("default")
  }

  private def fs = new Path(tables).getFileSystem(spark.sessionState.newHadoopConf())

  private def path(location: String): String = new Path(location).toUri.getPath.stripSuffix("/")

  /** Creates `input`, then `output` over it, refreshes `output` after a change and drops it, naming each by `create`,
    * `refresh` and `drop`. The view, which sums `input` unless it is a `projection`, must keep exact rows in
    * `Tables/dbo`, and DROP must leave nothing of it there.
    */
  private def lifecycle(input: String, output: String, projection: Boolean = false)(
      create: String,
      refresh: String,
      drop: String
  ): Unit = {
    def named(form: String, table: String): String  = if (form == "dbo") s"dbo.$table" else table
    def run(form: String)(statement: => Unit): Unit = if (form == "bare") notebook(statement) else statement
    def select(source: String): String =
      if (projection) s"SELECT region, amount FROM $source WHERE amount > 1"
      else s"SELECT region, SUM(amount) AS total_amount FROM $source GROUP BY region"
    val query = select(s"dbo.$input")
    run(create) {
      sql(s"CREATE TABLE ${named(create, input)} (region STRING, amount INT) USING DELTA")
      sql(s"INSERT INTO ${named(create, input)} VALUES ('east', 10), ('west', 20), ('east', 5)")
      sql(s"CREATE MATERIALIZED VIEW ${named(create, output)} AS ${select(named(create, input))}")
    }
    // The Delta table of the view: its own, or the backing table its public view reads.
    val data  = Seq(s"${output}__ivm_data", output).find(table => spark.catalog.tableExists(s"dbo.$table")).get
    val files = new Path(s"$tables/dbo/$data")
    path(sql(s"DESCRIBE DETAIL dbo.`$data`").head().getAs[String]("location")) shouldBe path(files.toString)
    assertMvCorrect(s"dbo.$output", query)
    if (create == "dbo" && refresh == "bare") notebook {
      sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $output AS ${select(input)}").collect()
      assertMvCorrect(output, select(input))
    }
    sql(s"INSERT INTO dbo.$input VALUES ('north', 7), ('west', 1)")
    run(refresh)(sql(s"REFRESH MATERIALIZED VIEW ${named(refresh, output)}").collect())
    assertMvCorrect(s"dbo.$output", query)
    run(drop)(sql(s"DROP MATERIALIZED VIEW ${named(drop, output)}").collect())
    spark.catalog.tableExists(s"dbo.$output") shouldBe false
    spark.catalog.tableExists(s"dbo.$data") shouldBe false
    Seq(TableIdentifier(output, Some("dbo")), TableIdentifier(output, Some(internal)), TableIdentifier(output))
      .flatMap(name => Seq(name, name.copy(table = name.table.toLowerCase(Locale.ROOT))))
      .flatMap(name => MvCatalog.lookupStored(spark, name)) shouldBe empty
    withClue(s"$files: ")(fs.exists(files) shouldBe false)
    Seq(output, s"${output}__ivm_data")
      .flatMap(table => Seq(s"$tables/$table", s"$tables/$internal/$table"))
      .filter(folder => fs.exists(new Path(folder))) shouldBe empty
  }

  it("creates, refreshes and drops a view by bare names in the lakehouse's default schema") {
    lifecycle("testTableInput", "testTableOutput_13")(create = "bare", refresh = "bare", drop = "bare")
  }

  it("creates, refreshes and drops a view by dbo names") {
    lifecycle("dboTableInput", "dboTableOutput_11")(create = "dbo", refresh = "dbo", drop = "dbo")
  }

  it("refreshes and drops by bare names a view created by dbo names") {
    lifecycle("mixedTableInput", "mixedTableOutput_1")(create = "dbo", refresh = "bare", drop = "bare")
  }

  it("refreshes and drops by dbo names a view created by bare names") {
    lifecycle("bareTableInput", "bareTableOutput_2")(create = "bare", refresh = "dbo", drop = "dbo")
  }

  it("creates, refreshes and drops by bare names a projection, which has no backing table") {
    lifecycle("projTableInput", "projTableOutput_3", projection = true)(
      create = "bare",
      refresh = "bare",
      drop = "bare"
    )
  }
}
