package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  ChangeFeedMode,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  OpenIvmOrphanedRegistrationException
}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

/** DROP VIEW and DROP TABLE of a materialized view's public view and backing table, run outside OpenIVM, leave its
  * registration (#377). Every statement that would act on that view, or refresh a view that reads it, refuses typed
  * before it changes anything and names DROP MATERIALIZED VIEW, which releases the registration, also once the
  * storage went with them (#433). A bare-name CREATE does not register such a view a second time, but still registers
  * past a bare row that another database holds. A view that reads a bare-name view of another database refreshes
  * until DDL outside OpenIVM drops that view.
  */
abstract class OrphanedRegistrationScenarios extends IvmParitySpecBase("orphaned-registration") {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.extensions" -> Seq(
      "io.delta.sql.DeltaSparkSessionExtension",
      "org.openivm.spark.OpenIvmSparkExtensions",
      classOf[FabricNameEncodingExtension].getName
    ).mkString(","),
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val Hash = "0123456789abcdef0123456789abcdef"

  private def body(src: String)   = s"SELECT k, SUM(v) AS s, COUNT(*) AS n FROM $src GROUP BY k"
  private def reads(view: String) = s"SELECT k, s FROM $view WHERE s > 15"
  private def definition(view: String, src: String) =
    s"$view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$Hash') AS ${body(src)}"

  private def id(view: String): TableIdentifier =
    spark.sessionState.sqlParser.parseMultipartIdentifier(view) match {
      case Seq(catalog, database, table) => TableIdentifier(table, Some(database), Some(catalog))
      case Seq(database, table)          => TableIdentifier(table, Some(database))
      case Seq(table)                    => TableIdentifier(table)
    }

  private def source(src: String): Unit = {
    sql(s"CREATE TABLE $src (id INT, k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 30), (4, 'c', 5)")
  }

  private def rows(view: String): Seq[MvMetadata] =
    Seq(id(view), MvCatalog.qualifiedName(spark, id(view)), TableIdentifier(id(view).table)).distinct
      .flatMap(MvCatalog.lookupStored(spark, _))

  /** Creates `view`, and `reader` over it, refreshes both after a change, then drops the view's public view and backing
    * table with plain Spark DDL, as a cleanup script would. Returns the registration and its Delta table's version.
    */
  private def orphan(view: String, src: String, reader: Option[String]): (MvMetadata, Long) = {
    source(src)
    sql(s"CREATE MATERIALIZED VIEW ${definition(view, src)}")
    reader.foreach(r => sql(s"CREATE MATERIALIZED VIEW $r AS ${reads(view)}"))
    sql(s"INSERT INTO $src VALUES (5, 'd', 40)")
    refreshMv(view)
    reader.foreach(refreshMv)
    val registered = rows(view)
    registered should have size 1
    sql(s"DROP VIEW $view")
    sql(s"DROP TABLE ${view}__ivm_data")
    registered.head -> DeltaTableVersion.requireLatest(spark, registered.head.location)
  }

  /** `statement` refuses with [[OpenIvmOrphanedRegistrationException]] for `view`, naming the DROP that releases it.
    * A statement may name the view with its catalog.
    */
  private def refuses(statement: String, view: String): Unit = {
    val failure = intercept[Exception](sql(statement).collect())
    val ident   = MvCommandHelper.sqlIdent(id(view).copy(catalog = None))
    withClue(s"$statement: ${failure.getMessage}: ") {
      val refused = Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).collectFirst {
        case orphaned: OpenIvmOrphanedRegistrationException => orphaned.view
      }
      refused.exists(_.endsWith(ident)) shouldBe true
      failure.getMessage should include("DROP MATERIALIZED VIEW")
      failure.getMessage should include(ident)
    }
  }

  /** The registration, its Delta table and the dropped relations are as `orphan` left them. */
  private def unchanged(view: String, left: (MvMetadata, Long)): Unit = {
    rows(view) shouldBe Seq(left._1)
    DeltaTableVersion.requireLatest(spark, left._1.location) shouldBe left._2
    spark.catalog.tableExists(view) shouldBe false
    spark.catalog.tableExists(s"${view}__ivm_data") shouldBe false
  }

  /** `view`, and its `readers`, are exact, and stay exact over changes and refreshes. */
  private def exact(view: String, src: String, readers: String*): Unit = {
    def check(): Unit = {
      assertMvCorrect(view, body(src))
      readers.foreach(reader => assertMvCorrect(reader, s"SELECT k, s FROM (${body(src)}) WHERE s > 15"))
    }
    check()
    sql(s"INSERT INTO $src VALUES (6, 'b', 7), (7, 'e', 50)")
    sql(s"DELETE FROM $src WHERE id = 1")
    refreshMv(view)
    readers.foreach(refreshMv)
    check()
    sql(s"UPDATE $src SET v = v + 10 WHERE k = 'c'")
    refreshMv(view)
    readers.foreach(refreshMv)
    check()
  }

  it("refuses CREATE, CREATE OR REPLACE, REFRESH and the eligibility probe of a view dropped outside OpenIVM") {
    val left = orphan("default.orq", "orq_src", None)
    Seq(
      s"CREATE MATERIALIZED VIEW ${definition("default.orq", "orq_src")}",
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${definition("default.orq", "orq_src")}",
      s"CREATE OR REPLACE MATERIALIZED VIEW ${definition("spark_catalog.default.orq", "orq_src")}",
      "REFRESH MATERIALIZED VIEW default.orq",
      s"REFRESH MATERIALIZED VIEW default.orq EXPECT QUERY HASH '$Hash' IF EXISTS",
      "ALTER MATERIALIZED VIEW default.orq SET REFRESH POLICY FULL",
      s"SHOW OPENIVM REFRESH ELIGIBILITY default.orq EXPECT QUERY HASH '$Hash'"
    ).foreach { statement =>
      refuses(statement, "default.orq")
      unchanged("default.orq", left)
    }
    sql("DROP MATERIALIZED VIEW default.orq")
    rows("default.orq") shouldBe empty
    sql(s"CREATE MATERIALIZED VIEW ${definition("default.orq", "orq_src")}")
    exact("default.orq", "orq_src")
  }

  it("refuses the refresh of a view that reads a view dropped outside OpenIVM, until DROP releases both") {
    orphan("default.orr", "orr_src", Some("default.orr_dn"))
    refuses("REFRESH MATERIALIZED VIEW default.orr_dn", "default.orr")
    sql("SELECT * FROM default.orr_dn").collect() should not be empty
    sql("DROP MATERIALIZED VIEW default.orr CASCADE")
    spark.catalog.tableExists("default.orr_dn") shouldBe false
    rows("default.orr") shouldBe empty
    rows("default.orr_dn") shouldBe empty
    sql(s"CREATE MATERIALIZED VIEW ${definition("default.orr", "orr_src")}")
    sql(s"CREATE MATERIALIZED VIEW default.orr_dn AS ${reads("default.orr")}")
    refreshMv("default.orr_dn")
    exact("default.orr", "orr_src", "default.orr_dn")
  }

  it("drops a view dropped outside OpenIVM whose storage went with it, and the view that reads it") {
    val (registered, _) = orphan("default.ors", "ors_src", Some("default.ors_dn"))
    // A lakehouse deletes a managed table's storage with its DROP TABLE (#433).
    val data = new org.apache.hadoop.fs.Path(registered.location)
    data.getFileSystem(spark.sessionState.newHadoopConf()).delete(data, true) shouldBe true
    sql("DROP MATERIALIZED VIEW default.ors CASCADE")
    spark.catalog.tableExists("default.ors_dn") shouldBe false
    rows("default.ors") shouldBe empty
    rows("default.ors_dn") shouldBe empty
    sql(s"CREATE MATERIALIZED VIEW ${definition("default.ors", "ors_src")}")
    sql(s"CREATE MATERIALIZED VIEW default.ors_dn AS ${reads("default.ors")}")
    refreshMv("default.ors_dn")
    exact("default.ors", "ors_src", "default.ors_dn")
  }

  it("releases a view whose backing table went with its storage while its public view remains") {
    Seq("default.orw", "orv").foreach { view =>
      withClue(view) {
        source(s"${view}_src")
        sql(s"CREATE MATERIALIZED VIEW ${definition(view, s"${view}_src")}")
        val registered = rows(view)
        registered should have size 1
        // A lakehouse's DROP TABLE of the managed backing table takes its storage and keeps the public view (#438).
        sql(s"DROP TABLE ${view}__ivm_data")
        val data = new org.apache.hadoop.fs.Path(registered.head.location)
        data.getFileSystem(spark.sessionState.newHadoopConf()).delete(data, true) shouldBe true
        sql(s"DROP MATERIALIZED VIEW $view")
        spark.sessionState.catalog.tableExists(id(view)) shouldBe false
        rows(view) shouldBe empty
        sql(s"CREATE MATERIALIZED VIEW ${definition(view, s"${view}_src")}")
        exact(view, s"${view}_src")
      }
    }
  }

  it("refuses a bare-name CREATE of a view dropped outside OpenIVM rather than register it twice") {
    val left = orphan("orb", "orb_src", Some("orb_dn"))
    refuses(s"CREATE MATERIALIZED VIEW ${definition("orb", "orb_src")}", "orb")
    unchanged("orb", left)
    refuses("REFRESH MATERIALIZED VIEW orb", "orb")
    unchanged("orb", left)
    refuses("REFRESH MATERIALIZED VIEW orb_dn", "orb")
    sql("DROP MATERIALIZED VIEW orb CASCADE")
    spark.catalog.tableExists("orb_dn") shouldBe false
    rows("orb") shouldBe empty
    rows("orb_dn") shouldBe empty
    sql(s"CREATE MATERIALIZED VIEW ${definition("orb", "orb_src")}")
    sql(s"CREATE MATERIALIZED VIEW orb_dn AS ${reads("orb")}")
    refreshMv("orb_dn")
    exact("orb", "orb_src", "orb_dn")
  }

  it("still registers a bare-name CREATE past a bare registration that another database holds") {
    sql("CREATE DATABASE orl_db")
    try {
      sql("USE orl_db")
      source("orl_src")
      sql(s"CREATE MATERIALIZED VIEW ${definition("orl", "orl_src")}")
    } finally sql("USE default")
    sql(s"CREATE MATERIALIZED VIEW ${definition("orl", "orl_db.orl_src")}")
    MvCatalog.lookupStored(spark, TableIdentifier("orl")) should not be empty
    MvCatalog.lookupStored(spark, TableIdentifier("orl", Some("default"))) should not be empty
    assertMvCorrect("orl_db.orl", body("orl_db.orl_src"))
    assertMvCorrect("default.orl", body("orl_db.orl_src"))
  }

  it("refreshes a view that reads a bare-name view of another database, until that view is dropped outside OpenIVM") {
    sql("CREATE DATABASE orh_db")
    try {
      sql("USE orh_db")
      source("orh_src")
      sql(s"CREATE MATERIALIZED VIEW ${definition("orh", "orh_src")}")
    } finally sql("USE default")
    sql(s"CREATE MATERIALIZED VIEW orh_dn AS ${reads("orh_db.orh")}")
    sql("INSERT INTO orh_db.orh_src VALUES (5, 'd', 40)")
    refreshMv("orh_db.orh")
    // The reader's dependency names the view without a database, and the current one holds neither of its relations.
    refreshMv("orh_dn")
    exact("orh_db.orh", "orh_db.orh_src", "orh_dn")
    sql("DROP VIEW orh_db.orh")
    sql("DROP TABLE orh_db.orh__ivm_data")
    refuses("REFRESH MATERIALIZED VIEW orh_dn", "orh")
    refuses("REFRESH MATERIALIZED VIEW orh", "orh")
    sql("DROP MATERIALIZED VIEW orh CASCADE")
    spark.catalog.tableExists("orh_dn") shouldBe false
    rows("orh") shouldBe empty
    rows("orh_dn") shouldBe empty
  }

  // CDF mode proves the reader's edge from its recorded CREATE snapshot; intercept mode needs its dependency map.
  if (changeFeedMode == ChangeFeedMode.Intercept)
    it("drops a view dropped outside OpenIVM that a lakehouse reports under its internal database, and others") {
      sql("CREATE DATABASE orf_x")
      sql("CREATE DATABASE orf_y")
      val keys = Seq(FabricNameEncoding.DatabaseKey, FabricNameEncoding.ReportedKey, FabricNameEncoding.ResolveKey)
      keys.zip(Seq("orf_x", "__fabric_encoded__orf_x_7d1f", "true")).foreach { case (k, v) => spark.conf.set(k, v) }
      try {
        orphan("orf_x.orf", "orf_x.orf_src", Some("orf_x.orf_dn"))
        rows("orf_x.orf_dn").flatMap(_.sourceTables).exists(_.endsWith("__fabric_encoded__orf_x_7d1f.orf")) shouldBe
          true
        // A view of the same name in another database drops while the dropped view's reader stays registered.
        source("orf_y.orf_src")
        sql(s"CREATE MATERIALIZED VIEW ${definition("orf_y.orf", "orf_y.orf_src")}")
        sql("DROP MATERIALIZED VIEW orf_y.orf")
        rows("orf_y.orf") shouldBe empty
        refuses("REFRESH MATERIALIZED VIEW orf_x.orf_dn", "orf_x.orf")
        sql("DROP MATERIALIZED VIEW orf_x.orf CASCADE")
        spark.catalog.tableExists("orf_x.orf_dn") shouldBe false
        rows("orf_x.orf") shouldBe empty
        rows("orf_x.orf_dn") shouldBe empty
      } finally keys.foreach(spark.conf.unset)
    }
}
