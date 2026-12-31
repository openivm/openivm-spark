package org.openivm.spark.commands

import java.io.File
import java.net.URI

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  OpenIvmOrphanedRegistrationException
}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

import scala.util.Try

/** dbt names a model's view by three parts, `spark_catalog.<schema>.<view>`, and a Fabric lakehouse reports each
  * schema's entries under an internal database that statements may name too (#344). Through any of these names, in a
  * plain database and in a lakehouse schema, a view whose own log aged past its retention finishes its refresh policy
  * switch, and a view a stopped switch left pinned to a version log cleanup removed refuses every refresh typed until
  * DROP and CREATE rebuild it, leaving no registration under any of its names.
  */
abstract class InterruptedSwitchDbtNamesScenarios extends IvmParitySpecBase("interrupted-switch-dbt-names") {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val Hash = "0123456789abcdef0123456789abcdef"

  /** A schema of the session catalog, as dbt and Fabric statements name its views. */
  private final class Schema(val name: String, val internal: Option[String]) {
    def view(table: String): String = s"spark_catalog.$name.$table"
    def names: Seq[String]          = name +: internal.toSeq
  }

  /** A plain database and a lakehouse schema, whose entries the catalog reports under an internal database. */
  private def schemas(tag: String): Seq[Schema] = {
    sql(s"CREATE DATABASE isd_p$tag")
    Seq(
      new Schema(s"isd_p$tag", None),
      new Schema(s"isd_f$tag", Some(FabricLakehouseCatalog.schema(spark, s"isd_f$tag")))
    )
  }

  private def id(view: String): TableIdentifier =
    spark.sessionState.sqlParser.parseMultipartIdentifier(view) match {
      case Seq(catalog, database, table) => TableIdentifier(table, Some(database), Some(catalog))
      case Seq(database, table)          => TableIdentifier(table, Some(database))
      case Seq(table)                    => TableIdentifier(table)
    }

  private def location(view: String): String =
    MvCatalog
      .lookup(spark, id(view))
      .orElse(MvCatalog.lookup(spark, id(view).copy(catalog = None)))
      .getOrElse(fail(s"$view is not registered"))
      .location

  private def having(src: String) =
    s"SELECT region, SUM(amount) AS total FROM $src GROUP BY region HAVING SUM(amount) > 25"
  private def reads(view: String) = s"SELECT region, total FROM $view WHERE total > 30"

  private def source(src: String): Unit = {
    sql(s"CREATE TABLE $src (id INT, region STRING, amount INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'a', 10), (2, 'b', 30), (3, 'c', 20), (4, 'a', 25), (5, 'd', 40)")
  }

  private def definition(view: String, body: String) =
    s"$view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$Hash') REFRESH POLICY FULL AS $body"

  /** CREATE under REFRESH POLICY FULL, with a checkpoint at every commit of the view's table. */
  private def create(view: String, body: String): Unit = {
    val interval = "spark.databricks.delta.properties.defaults.checkpointInterval"
    spark.conf.set(interval, "1")
    try sql(s"CREATE MATERIALIZED VIEW ${definition(view, body)}")
    finally spark.conf.unset(interval)
  }

  private def reader(view: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW ${view}_dep TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$Hash') AS " +
        reads(view)
    )

  /** Dates the log files of the table at `location` up to version `upTo` a month back, past the log retention. */
  private def age(location: String, upTo: Long = Long.MaxValue): Unit = {
    val month = System.currentTimeMillis() - 31L * 24 * 3600 * 1000
    new File(new URI(s"$location/_delta_log"))
      .listFiles()
      .filter(f => f.isFile && f.getName.matches("\\d{20}\\..*") && f.getName.take(20).toLong <= upTo)
      .foreach(f => require(f.setLastModified(month)))
    DeltaLog.clearCache()
  }

  private def switch(view: String): Unit = sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY AUTO")

  private def guarded(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$Hash' IF EXISTS").head().getAs[String]("outcome")

  /** Stops `view`'s switch after the rewrite, once log cleanup removed the version the switch pinned, as a switch that
    * stopped before #344 left it. Returns the location of the view's table.
    */
  private def wedge(view: String, src: String, dependent: Boolean): String = {
    source(src)
    create(view, having(src))
    if (dependent) reader(view)
    sql(s"INSERT INTO $src VALUES (10, 'c', 45), (11, 'e', 7)")
    val table  = location(view)
    val pinned = DeltaTableVersion.requireLatest(spark, table)
    val failure = intercept[Exception] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize {
        age(table, upTo = pinned)
        // A month without a commit: the next checkpoint lets log cleanup delete the version the switch pinned.
        spark.sql(s"VACUUM delta.`$table` RETAIN 168 HOURS").collect()
        DeltaLog.clearCache()
        require(Try(DeltaLog.forTable(spark, new Path(table)).getSnapshotAt(pinned)).isFailure, "pin kept")
        throw new IllegalStateException("stopped")
      }(switch(view))
    }
    Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).map(_.getMessage).toList should
      contain("stopped")
    intercept[Exception](spark.table(view).collect())
    table
  }

  private def refuses(statement: String, expected: String*): Unit = {
    val refused = intercept[Exception](sql(statement).collect())
    withClue(s"$statement: ${refused.getMessage}: ") {
      refused shouldBe an[AnalysisException]
      expected.foreach(text => refused.getMessage should include(text))
    }
  }

  /** The registrations of `table` in `schema`, under its own name, its internal database's or no database. */
  private def rows(schema: Schema, table: String): Seq[MvMetadata] =
    MvCatalog.list(spark).filter { meta =>
      meta.name.table.equalsIgnoreCase(table) && meta.name.database.forall(db =>
        schema.names.exists(_.equalsIgnoreCase(db))
      )
    }

  /** One registration, under the schema's own name, with neither a journal nor a pin left. */
  private def settled(schema: Schema, table: String): Unit = {
    val registered = rows(schema, table)
    registered.map(_.name.database) shouldBe Seq(Some(schema.name))
    registered.head.properties.keySet.intersect(
      Set(
        MvMetadata.SourceVersionAdvancePreMvVersionKey,
        MvMetadata.SourceVersionAdvanceCascadePathKey,
        RefreshPolicyTransition.ViewPinVersionKey
      )
    ) shouldBe empty
  }

  /** DROP removed the view's relations, its registration under every name and its files. */
  private def dropped(schema: Schema, table: String, files: String): Unit = {
    Seq(table, s"${table}__ivm_data", s"${table}_dep").foreach { relation =>
      withClue(relation)(spark.catalog.tableExists(schema.view(relation)) shouldBe false)
      rows(schema, relation) shouldBe empty
    }
    val path = new Path(files)
    path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path) shouldBe false
  }

  /** The view, and its reader when `dependent`, are exact and stay exact over changes and dbt's guarded refreshes. */
  private def exact(view: String, src: String, dependent: Boolean): Unit = {
    def check(): Unit = {
      assertMvCorrect(view, having(src))
      if (dependent) assertMvCorrect(s"${view}_dep", reads(s"(${having(src)})"))
    }
    if (dependent) guarded(s"${view}_dep")
    check()
    sql(s"INSERT INTO $src VALUES (12, 'e', 30), (13, 'f', 26)")
    sql(s"DELETE FROM $src WHERE id = 2")
    guarded(view) should not be "absent"
    if (dependent) guarded(s"${view}_dep")
    check()
  }

  it("finishes a switch by three-part names of a view whose own log aged, in a database and a lakehouse schema") {
    schemas("a").foreach { schema =>
      val (view, src) = (schema.view("isd_a"), schema.view("isd_a_src"))
      source(src)
      create(view, having(src))
      reader(view)
      sql(s"INSERT INTO $src VALUES (10, 'c', 45), (11, 'e', 7)")
      age(location(view))
      switch(view)
      settled(schema, "isd_a")
      exact(view, src, dependent = true)
    }
  }

  it("refuses every refresh of a wedged view typed by each of its names, until DROP and CREATE rebuild it") {
    schemas("r").foreach { schema =>
      val (view, src) = (schema.view("isd_r"), schema.view("isd_r_src"))
      val files       = wedge(view, src, dependent = true)
      val names = Seq(view, s"${schema.name}.isd_r") ++ schema.internal.toSeq.flatMap { internal =>
        Seq(s"$internal.isd_r", s"spark_catalog.$internal.isd_r")
      }
      names.foreach { name =>
        Seq("", s" EXPECT QUERY HASH '$Hash' IF EXISTS").foreach { guard =>
          // A name under the internal database refuses as the view its row was published as.
          refuses(
            s"REFRESH MATERIALIZED VIEW $name$guard",
            "interrupted refresh policy change",
            "DROP MATERIALIZED VIEW ",
            s"`${schema.name}`.`isd_r` CASCADE, which also drops the views and streaming tables that read it, and CREATE"
          )
        }
      }
      refuses(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY FULL", "interrupted refresh policy change")
      refuses(s"REFRESH MATERIALIZED VIEW ${view}_dep", "cannot read upstream materialized view", "CREATE both again")
      sql(s"DROP MATERIALIZED VIEW $view CASCADE")
      dropped(schema, "isd_r", files)
      create(view, having(src))
      reader(view)
      switch(view)
      settled(schema, "isd_r")
      exact(view, src, dependent = true)
    }
  }

  it("drops a wedged view by the internal database of its lakehouse schema") {
    val schema      = schemas("i").last
    val (view, src) = (schema.view("isd_i"), schema.view("isd_i_src"))
    val files       = wedge(view, src, dependent = true)
    val drop        = s"DROP MATERIALIZED VIEW ${schema.internal.get}.isd_i"
    refuses(drop, "OPENIVM_DROP_RESTRICTED", "isd_i_dep")
    sql(s"$drop CASCADE")
    dropped(schema, "isd_i", files)
    create(view, having(src))
    switch(view)
    settled(schema, "isd_i")
    exact(view, src, dependent = false)
  }

  it("rebuilds a wedged view no other view reads with CREATE OR REPLACE of its definition by its three-part name") {
    schemas("o").foreach { schema =>
      val (view, src) = (schema.view("isd_o"), schema.view("isd_o_src"))
      wedge(view, src, dependent = false)
      sql(s"CREATE OR REPLACE MATERIALIZED VIEW ${definition(view, having(src))}")
      settled(schema, "isd_o")
      switch(view)
      settled(schema, "isd_o")
      exact(view, src, dependent = false)
    }
  }

  it("refuses CREATE OR REPLACE of a wedged view another view reads, naming DROP and CREATE, which rebuild both") {
    schemas("c").foreach { schema =>
      val (view, src) = (schema.view("isd_c"), schema.view("isd_c_src"))
      val files       = wedge(view, src, dependent = true)
      refuses(
        s"CREATE OR REPLACE MATERIALIZED VIEW ${definition(view, having(src))}",
        "other materialized views or streaming tables read it",
        "which also drops the views and streaming tables that read it, and CREATE them again"
      )
      sql(s"DROP MATERIALIZED VIEW $view CASCADE")
      dropped(schema, "isd_c", files)
      create(view, having(src))
      reader(view)
      exact(view, src, dependent = true)
    }
  }

  it("drops a wedged view whose public view and backing table were dropped by hand, and CREATE rebuilds it") {
    schemas("h").foreach { schema =>
      val (view, src) = (schema.view("isd_h"), schema.view("isd_h_src"))
      val files       = wedge(view, src, dependent = false)
      sql(s"DROP VIEW $view")
      sql(s"DROP TABLE ${view}__ivm_data")
      schema.internal.foreach { internal =>
        // A notebook runs in the lakehouse's internal database; its CREATE addresses the row dbt's name published.
        spark.catalog.setCurrentDatabase(internal)
        try {
          val refused =
            intercept[Exception](sql(s"CREATE MATERIALIZED VIEW ${definition("isd_h", having(src))}").collect())
          withClue(s"${refused.getMessage}: ") {
            Iterator
              .iterate[Throwable](refused)(_.getCause)
              .takeWhile(_ != null)
              .exists(_.isInstanceOf[OpenIvmOrphanedRegistrationException]) shouldBe true
            refused.getMessage should include("DROP MATERIALIZED VIEW")
          }
        } finally spark.catalog.setCurrentDatabase("default")
        rows(schema, "isd_h").map(_.name.database) shouldBe Seq(Some(schema.name))
      }
      sql(s"DROP MATERIALIZED VIEW $view")
      dropped(schema, "isd_h", files)
      create(view, having(src))
      switch(view)
      settled(schema, "isd_h")
      exact(view, src, dependent = false)
    }
  }
}
