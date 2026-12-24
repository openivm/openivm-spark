package org.openivm.spark.commands

import java.io.File

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.streaming.StreamingTableMetadata

/** A dbt run re-issues CREATE STREAMING TABLE for every streaming table, and a notebook may spell a table and its
  * source another way: bare in its current database, qualified by schema or catalog, or under the internal database a
  * Fabric lakehouse reports for a schema (#328). When every relation resolves to the catalog entry the CREATE recorded, the
  * re-issue resumes the stream from its checkpoint and keeps the recorded definition. A source that resolves to
  * another table, or a changed query, is still refused.
  */
class StreamingResumeSourceNamesCdfSpec extends IvmParitySpecBase("streaming-resume-source-names") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                  -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey         -> "false",
    FeatureGate.StreamingCheckpointArchiveUriKey -> new File(warehouseDir, "archive").toURI.toString
  )

  override def afterAll(): Unit =
    try if (spark != null) spark.streams.active.foreach(_.stop())
    finally super.afterAll()

  private val Refused = "has a different semantic definition"

  private def declare(target: String, query: String): String =
    s"CREATE STREAMING TABLE $target TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS $query"

  /** Runs `statement` in `database`, or in the session's own, and drains the stream it starts. */
  private def issue(database: Option[String])(statement: String): Unit = {
    database.foreach(spark.catalog.setCurrentDatabase)
    try {
      val id = sql(statement).head().getAs[String]("query_id")
      Option(spark.streams.get(id)).getOrElse(fail("The stream did not start")).processAllAvailable()
    } finally spark.catalog.setCurrentDatabase("default")
  }

  /** The recorded definition and the Delta table of streaming table `name`. */
  private def generation(name: String): (String, String) = {
    val parts =
      StreamingTableMetadata.publishedName(spark, spark.sessionState.sqlParser.parseMultipartIdentifier(name))
    val target = StreamingTableMetadata.resolveDeltaTarget(spark, parts, requireTableIdMarker = true)
    StreamingTableMetadata.readManifest(spark, target).definitionHash ->
      sql(s"DESCRIBE DETAIL $name").head().getAs[String]("id")
  }

  private def ids(name: String): Seq[Int] = spark.table(name).select("id").collect().map(_.getInt(0)).sorted.toSeq

  /** Schema `db` holding Delta table `src`, a lakehouse schema when `lakehouse`. Returns the database the catalog keeps
    * its entries under.
    */
  private def schema(db: String, lakehouse: Boolean): String = {
    val database =
      if (lakehouse) FabricLakehouseCatalog.schema(spark, db)
      else { sql(s"CREATE DATABASE $db"); db }
    sql(s"CREATE TABLE $db.src (id INT) USING DELTA")
    sql(s"INSERT INTO $db.src VALUES (1)")
    database
  }

  /** Creates `db.st` over `db.src` spelled as `created` in `createdIn`, stops it and re-issues it spelled as
    * `reissued` in `reissuedIn`, where `<internal>` stands for the database the catalog keeps the schema's entries
    * under. The stream resumes from its checkpoint with its recorded definition and Delta table, and a later re-issue
    * spelled as created still matches.
    */
  private def resumes(db: String, lakehouse: Boolean, query: String => String = s => s"SELECT id FROM STREAM $s")(
      createdIn: Option[String],
      created: (String, String)
  )(reissuedIn: Option[String], reissued: (String, String)): Unit = {
    val database              = schema(db, lakehouse)
    def spelled(name: String) = name.replace("<internal>", database)
    def statement(names: (String, String)) =
      declare(spelled(names._1), query(spelled(names._2)))
    issue(createdIn.map(spelled))(statement(created))
    val recorded = generation(s"$db.st")
    sql(s"ALTER STREAMING TABLE $db.st STOP").collect()
    sql(s"INSERT INTO $db.src VALUES (2)")
    issue(reissuedIn.map(spelled))(statement(reissued))
    ids(s"$db.st") shouldBe Seq(1, 2)
    generation(s"$db.st") shouldBe recorded
    sql(s"ALTER STREAMING TABLE $db.st STOP").collect()
    sql(s"INSERT INTO $db.src VALUES (3)")
    issue(createdIn.map(spelled))(statement(created))
    ids(s"$db.st") shouldBe Seq(1, 2, 3)
    generation(s"$db.st") shouldBe recorded
    sql(s"ALTER STREAMING TABLE $db.st STOP").collect()
  }

  it("resumes a stream re-issued under the internal database of its lakehouse schema") {
    resumes("srn_enc", lakehouse = true)(None, ("srn_enc.st", "srn_enc.src"))(
      None,
      ("<internal>.st", "<internal>.src")
    )
  }

  it("resumes a stream re-issued by bare names in the internal current database") {
    resumes("srn_use", lakehouse = true)(None, ("srn_use.st", "srn_use.src"))(Some("<internal>"), ("st", "src"))
  }

  it("resumes a stream created by bare names in the internal database and re-issued under it from elsewhere") {
    resumes("srn_bare", lakehouse = true)(Some("<internal>"), ("st", "src"))(
      None,
      ("<internal>.st", "<internal>.src")
    )
  }

  it("resumes a stream re-issued by bare names in its own database") {
    resumes("srn_plain", lakehouse = false)(None, ("srn_plain.st", "srn_plain.src"))(Some("srn_plain"), ("st", "src"))
  }

  it("resumes a stream created by bare names and re-issued by qualified names from another database") {
    resumes("srn_rev", lakehouse = false)(Some("srn_rev"), ("st", "src"))(None, ("srn_rev.st", "srn_rev.src"))
  }

  it("resumes a stream re-issued by catalog-qualified names") {
    resumes("srn_cat", lakehouse = false)(None, ("srn_cat.st", "srn_cat.src"))(
      None,
      ("spark_catalog.srn_cat.st", "spark_catalog.srn_cat.src")
    )
  }

  it("resumes a change feed stream created by catalog-qualified names and re-issued by bare names in its database") {
    resumes(
      "srn_feed",
      lakehouse = false,
      s => s"SELECT id FROM STREAM($s) WITH ('changeFeedMode' = 'cdf', 'skipChangeCommits' = 'false')"
    )(None, ("spark_catalog.srn_feed.st", "spark_catalog.srn_feed.src"))(Some("srn_feed"), ("st", "src"))
  }

  it("resumes a stream whose CTE reads its source under the internal database") {
    resumes("srn_cte", lakehouse = true, s => s"WITH fed AS (SELECT id FROM STREAM $s) SELECT id FROM fed")(
      None,
      ("srn_cte.st", "srn_cte.src")
    )(None, ("<internal>.st", "<internal>.src"))
  }

  it("refuses a re-issue whose source resolves to another table") {
    val database = schema("srn_one", lakehouse = true)
    schema("srn_two", lakehouse = false)
    issue(None)(declare("srn_one.st", "SELECT id FROM STREAM srn_one.src"))
    val recorded = generation("srn_one.st")
    sql("ALTER STREAMING TABLE srn_one.st STOP").collect()
    intercept[Exception] {
      issue(None)(declare(s"$database.st", "SELECT id FROM STREAM srn_two.src"))
    }.getMessage should include(Refused)
    generation("srn_one.st") shouldBe recorded
  }

  it("refuses a re-issue that changes the query however its source is spelled") {
    val database = schema("srn_query", lakehouse = true)
    issue(None)(declare("srn_query.st", "SELECT id FROM STREAM srn_query.src"))
    val recorded = generation("srn_query.st")
    sql("ALTER STREAMING TABLE srn_query.st STOP").collect()
    intercept[Exception] {
      issue(Some(database))(declare("st", "SELECT id + 1 AS id FROM STREAM src"))
    }.getMessage should include(Refused)
    generation("srn_query.st") shouldBe recorded
  }
}
