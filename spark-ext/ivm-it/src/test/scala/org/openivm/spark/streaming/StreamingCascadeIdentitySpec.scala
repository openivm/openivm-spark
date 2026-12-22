package org.openivm.spark.streaming

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import java.io.File

abstract class StreamingCascadeIdentityCases extends IvmParitySpecBase("stream-cascade-identity") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StreamingCheckpointArchiveUriKey -> new File(warehouseDir, "archive").toURI.toString)

  private def metadata(name: String) = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(name))

  private def createView(name: String, source: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW $name AS SELECT id FROM $source").collect()

  private def start(name: String, rebuild: Boolean = false) = {
    val options = if (rebuild) "OPTIONS ('onQueryChange'='rebuild')" else ""
    val value   = if (rebuild) "id + 10" else "id"
    val id = sql(
      s"CREATE STREAMING TABLE $name $options TBLPROPERTIES ('delta.enableChangeDataFeed'='true') " +
        s"AS SELECT $value AS id FROM STREAM ${name}_src"
    ).head().getAs[String]("query_id")
    val query = Option(spark.streams.get(id)).getOrElse(fail("Missing streaming writer"))
    query.processAllAvailable()
    query
  }

  private def root(name: String) = {
    sql(s"CREATE TABLE ${name}_src USING DELTA AS SELECT 1 AS id").collect()
    start(name)
  }

  private def alias(name: String, source: String): Unit = {
    val location = spark.sql(s"DESCRIBE DETAIL $source").head().getAs[String]("location")
    spark.sql(s"CREATE TABLE $name USING DELTA LOCATION '$location'").collect()
  }

  private val left  = s"sci_${modeLabel}_bronze"
  private val right = s"sci_${modeLabel}_silver"

  override def beforeAll(): Unit = {
    super.beforeAll()
    sql(s"CREATE DATABASE $left").collect()
    sql(s"CREATE DATABASE $right").collect()
  }

  override def afterAll(): Unit =
    try spark.streams.active.foreach(_.stop())
    finally super.afterAll()

  Seq("drop", "rebuild").foreach { action =>
    it(s"preserves a same-named source's unrelated MV and its descendant on streaming $action") {
      val parent    = s"$left.trades_$action"
      val unrelated = s"$right.trades_$action"
      val child     = s"$left.related_$action"
      val other     = s"$right.related_$action"
      val writer    = root(parent)
      createView(child, parent)
      createView(s"${child}_leaf", child)
      sql(s"CREATE TABLE $unrelated USING DELTA AS SELECT 100 AS id").collect()
      val previous = spark.catalog.currentDatabase
      spark.catalog.setCurrentDatabase(right)
      try createView(other, s"trades_$action")
      finally spark.catalog.setCurrentDatabase(previous)
      createView(s"${other}_leaf", other)
      val saved = Seq(other, s"${other}_leaf").map(name => name -> metadata(name).get)
      if (action == "drop") {
        sql(s"DROP STREAMING TABLE $parent").collect()
        spark.catalog.tableExists(parent) shouldBe false
      } else {
        start(parent, rebuild = true).stop()
        assertMvCorrect(parent, "SELECT 11 AS id")
      }
      writer.isActive shouldBe false
      Seq(child, s"${child}_leaf").foreach { name =>
        spark.catalog.tableExists(name) shouldBe false
        metadata(name) shouldBe empty
      }
      saved.foreach { case (name, record) =>
        spark.catalog.tableExists(name) shouldBe true
        metadata(name) shouldBe Some(record)
        assertMvCorrect(name, "SELECT 100 AS id")
      }
      assertMvCorrect(unrelated, "SELECT 100 AS id")
    }
  }

  it("includes a differently named physical alias and its indirect descendant") {
    val parent = s"$left.aliased"
    val link   = s"$right.external_name"
    val child  = s"$left.alias_reader"
    root(parent)
    alias(link, parent)
    createView(child, s"`$right`.`external_name` AS a")
    createView(s"${child}_leaf", child)
    alias(s"$right.full_alias", parent)
    sql(s"CREATE MATERIALIZED VIEW ${child}_full REFRESH POLICY FULL AS SELECT id FROM $right.full_alias").collect()
    sql(s"DROP STREAMING TABLE $parent").collect()
    Seq(child, s"${child}_leaf", s"${child}_full").foreach { name =>
      spark.catalog.tableExists(name) shouldBe false
      metadata(name) shouldBe empty
    }
  }

  it("finds a FULL reader of the physical Delta path without a matching source name") {
    val parent = s"$left.path_parent"
    val child  = s"$right.path_child"
    root(parent)
    val path = spark.sql(s"DESCRIBE DETAIL $parent").head().getAs[String]("location")
    sql(s"CREATE MATERIALIZED VIEW $child REFRESH POLICY FULL AS SELECT id FROM delta.`$path`").collect()
    assertMvCorrect(child, "SELECT 1 AS id")
    sql(s"DROP STREAMING TABLE $parent").collect()
    spark.catalog.tableExists(child) shouldBe false
    metadata(child) shouldBe empty
  }

  it("refuses a stale same-path source generation before stopping the streaming writer") {
    val parent = s"$left.replaced"
    val view   = s"$left.prior"
    sql(s"CREATE TABLE $parent USING DELTA AS SELECT 10 AS id").collect()
    createView(view, parent)
    val saved = metadata(view).get
    sql(s"DROP TABLE $parent").collect()
    val writer = root(parent)
    val target = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(left, "replaced"), requireTableIdMarker = true)
    try {
      intercept[AnalysisException](sql(s"DROP STREAMING TABLE $parent").collect()).getMessage should
        include("Cannot prove materialized cascade")
      writer.isActive shouldBe true
      StreamingTableMetadata.resolveDeltaTarget(spark, target.name, requireTableIdMarker = true) shouldBe target
      metadata(view) shouldBe Some(saved)
      assertMvCorrect(view, "SELECT 10 AS id")
      assertMvCorrect(parent, "SELECT 1 AS id")
    } finally writer.stop()
  }

  it("refuses an alias repointed to a different table before writing a rebuild journal") {
    val parent = s"$left.original"
    val link   = s"$right.repointed"
    val view   = s"$left.old_alias_view"
    val writer = root(parent)
    alias(link, parent)
    createView(view, link)
    val saved = metadata(view).get
    sql(s"DROP TABLE $link").collect()
    sql(s"CREATE TABLE $link USING DELTA AS SELECT 77 AS id").collect()
    val target = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(left, "original"), requireTableIdMarker = true)
    try {
      intercept[AnalysisException](start(parent, rebuild = true)).getMessage should include(
        "Cannot prove materialized cascade"
      )
      writer.isActive shouldBe true
      StreamingTableMetadata.pendingResetIntent(spark, target) shouldBe None
      metadata(view) shouldBe Some(saved)
      assertMvCorrect(view, "SELECT 1 AS id")
      assertMvCorrect(parent, "SELECT 1 AS id")
    } finally writer.stop()
  }

  it("refuses a former alias that now resolves to multiple Delta inputs") {
    val parent = s"$left.multi"
    val link   = s"$right.multi_alias"
    val child  = s"$right.multi_reader"
    val writer = root(parent)
    alias(link, parent)
    createView(child, link)
    val saved = metadata(child).get
    sql(s"DROP TABLE $link").collect()
    sql(s"CREATE VIEW $link AS SELECT id FROM $parent UNION ALL SELECT id FROM ${parent}_src").collect()
    try {
      intercept[AnalysisException](sql(s"DROP STREAMING TABLE $parent").collect()).getMessage should
        include("ambiguous or missing source")
      writer.isActive shouldBe true
      metadata(child) shouldBe Some(saved)
      assertMvCorrect(child, "SELECT 1 AS id")
    } finally writer.stop()
  }

  Seq("to", "from").foreach { direction =>
    it(s"refuses a rebind $direction the stream after a second reader advances the shared ledger") {
      val parent = s"$left.destination_$direction"
      val source = s"$right.alternate_$direction"
      val link   = s"$right.changed_link_$direction"
      val older  = s"$right.older_$direction"
      val newer  = s"$right.newer_$direction"
      val writer = root(parent)
      sql(s"CREATE TABLE $source USING DELTA AS SELECT 55 AS id").collect()
      val (before, after) = if (direction == "to") (source, parent) else (parent, source)
      alias(link, before)
      createView(older, link)
      sql(s"DROP TABLE $link").collect()
      alias(link, after)
      createView(newer, link)
      try {
        intercept[AnalysisException](sql(s"DROP STREAMING TABLE $parent").collect()).getMessage should
          include("Cannot prove materialized cascade")
        writer.isActive shouldBe true
        assertMvCorrect(older, s"SELECT id FROM $before")
        assertMvCorrect(newer, s"SELECT id FROM $after")
      } finally writer.stop()
    }
  }
}

class StreamingCascadeIdentitySpec    extends StreamingCascadeIdentityCases with InterceptMode
class StreamingCascadeIdentityCdfSpec extends StreamingCascadeIdentityCases with CdfMode
