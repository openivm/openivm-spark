package org.openivm.spark.commands

import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.openivm.spark.common.{DeltaTableVersion, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class PublicationPreflightCdfSpec extends IvmParitySpecBase("publication-preflight") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.databricks.delta.stats.collect"                   -> "true",
    DeltaSQLConf.DELETION_VECTORS_USE_METADATA_ROW_INDEX.key -> "true"
  )

  private def head(out: String) = DeltaTableVersion.registeredDeltaLogOption(spark, out).get.update()

  private def publish(out: String, query: String, options: String = ""): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW ${out}_mv TBLPROPERTIES ('openivm.publish.table'='$out'," +
        s"'openivm.publish.replace'='true'$options) REFRESH POLICY FULL AS $query"
    )

  private def refused(out: String, query: String, reason: String): Unit = {
    val before = head(out)
    val error  = intercept[Exception](publish(out, query))
    error.getMessage.toLowerCase(java.util.Locale.ROOT) should include(reason)
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(out + "_mv")) shouldBe None
    head(out).version shouldBe before.version
    head(out).metadata.id shouldBe before.metadata.id
  }

  Seq("array(1)", "named_struct('v',1)", "map('v',1)").zipWithIndex.foreach { case (value, i) =>
    it(s"preflights exact CDF before adding a nested $value column to an unowned table") {
      val out = s"pft_nested_$i"
      sql(s"CREATE TABLE ${out}_src USING DELTA AS SELECT 1 AS k, $value AS items")
      sql(s"CREATE TABLE $out USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS SELECT 1 AS k")
      refused(out, s"SELECT k,items FROM ${out}_src", "exact publication changes")
    }
  }

  Seq(
    ("only", "PARTITIONED BY", "k", "partition"),
    ("type", "PARTITIONED BY", "items AS k,v", "partition"),
    ("cluster", "CLUSTER BY", "items AS k,v", "cluster")
  ).foreach { case (suffix, layout, columns, reason) =>
    it(s"preflights an incompatible inherited layout ($suffix)") {
      val out = s"pft_$suffix"
      sql(s"CREATE TABLE ${out}_src USING DELTA AS SELECT 1 AS k, 2 AS v, array(1) AS items")
      sql(s"CREATE TABLE $out (k INT,v INT) USING DELTA $layout (k)")
      refused(out, s"SELECT $columns FROM ${out}_src", reason)
    }
  }

  it("retains the declared spelling of an inherited partition through takeover and refresh") {
    val out   = "pft_spelling"
    val query = "SELECT k AS K,v FROM pft_spelling_src"
    sql("CREATE TABLE pft_spelling_src USING DELTA AS SELECT 1 AS k,2 AS v")
    sql(s"CREATE TABLE $out (k INT,v INT) USING DELTA PARTITIONED BY (k)")
    publish(out, query)
    head(out).metadata.partitionColumns shouldBe Seq("K")
    assertMvCorrect(out, query)
    sql("INSERT INTO pft_spelling_src VALUES (2,3)")
    refreshMv(out + "_mv")
    head(out).metadata.partitionColumns shouldBe Seq("K")
    assertMvCorrect(out, query)
  }

  Seq("takeover", "append").foreach { phase =>
    it(s"refuses an empty string in an inherited public partition before committing the $phase") {
      val out  = s"pft_empty_$phase"
      val src  = out + "_src"
      val view = out + "_mv"
      val body = s"SELECT DISTINCT k,v FROM $src"
      sql(s"CREATE TABLE $src (k INT,v STRING) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,'a'),(2,NULL)")
      sql(s"CREATE TABLE $out (v STRING,k INT) USING DELTA PARTITIONED BY (v)")
      val ddl = s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('openivm.publish.table'='$out'," +
        s"'openivm.publish.replace'='true') CLUSTER BY (k) AS $body"
      if (phase == "append") sql(ddl)
      val before = head(out)
      sql(s"INSERT INTO $src VALUES (4,'')")
      val failure = intercept[Exception] {
        if (phase == "append") refreshMv(view) else sql(ddl).collect()
      }
      Iterator
        .iterate[Throwable](failure)(_.getCause)
        .takeWhile(_ != null)
        .map(_.toString)
        .mkString(" ") should include(
        "Cannot preserve public partition"
      )
      head(out).version shouldBe before.version
      head(out).metadata shouldBe before.metadata
      assertMvCorrect(view, body)
      if (phase == "append") assertMvCorrect(out, s"SELECT k,v FROM $src WHERE k <> 4")
      else assertMvCorrect(out, s"SELECT k,v FROM $src WHERE false")
    }
  }

  it("rejects partitioning every visible DISTINCT column before registering a fresh publisher") {
    sql("CREATE TABLE pft_fresh_src USING DELTA AS SELECT 1 AS k")
    val error = intercept[Exception] {
      sql(
        "CREATE MATERIALIZED VIEW pft_fresh_mv TBLPROPERTIES ('openivm.publish.table'='pft_fresh') " +
          "PARTITIONED BY (k) REFRESH POLICY INCREMENTAL STRICT AS " +
          "SELECT DISTINCT k FROM pft_fresh_src"
      )
    }
    error should not be a[org.apache.spark.sql.catalyst.parser.ParseException]
    error.getMessage.toLowerCase(java.util.Locale.ROOT) should include("partition")
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("pft_fresh_mv")) shouldBe None
    spark.catalog.tableExists("pft_fresh") shouldBe false
  }

  it("checks the change feed being enabled by a nested column reorder before takeover") {
    val out = "pft_enable"
    sql("CREATE TABLE pft_enable_src USING DELTA AS SELECT 1 AS k, array(1) AS items")
    sql(
      s"CREATE TABLE $out USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='false') AS SELECT * FROM pft_enable_src"
    )
    val before = head(out)
    intercept[IllegalArgumentException] {
      publish(out, "SELECT items,k FROM pft_enable_src", ",'delta.enableChangeDataFeed'='true'")
    }.getMessage should include("exact publication changes")
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(out + "_mv")) shouldBe None
    head(out).version shouldBe before.version
  }

  it("preflights the declared stats columns instead of reinstating the old list after a drop") {
    val out = "pft_stats"
    sql("CREATE TABLE pft_stats_src USING DELTA AS SELECT 1 AS k, 2 AS v")
    sql(
      s"CREATE TABLE $out USING DELTA TBLPROPERTIES ('delta.dataSkippingStatsColumns'='obsolete,v') " +
        "AS SELECT 0 AS k, 0 AS v, 3 AS obsolete"
    )
    val query = "SELECT k,v FROM pft_stats_src"
    publish(out, query, ",'delta.dataSkippingStatsColumns'='k'")
    head(out).metadata.configuration("delta.dataSkippingStatsColumns") shouldBe "k"
    assertMvCorrect(out, query)
  }

  it("preflights deletion vectors using the new setting for a partial file delete") {
    val out = "pft_vectors"
    sql("CREATE TABLE pft_vectors_src USING DELTA AS SELECT id FROM range(3)")
    sql(
      s"CREATE TABLE $out USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors'='true') " +
        "AS SELECT /*+ COALESCE(1) */ id FROM range(4)"
    )
    val before = head(out)
    before.numOfFiles shouldBe 1L
    val query = "SELECT id FROM pft_vectors_src"
    publish(out, query, ",'delta.enableDeletionVectors'='false'")
    val after = head(out)
    after.metadata.id shouldBe before.metadata.id
    after.metadata.configuration("delta.enableDeletionVectors") shouldBe "false"
    after.allFiles.collect().forall(_.deletionVector == null) shouldBe true
    assertMvCorrect(out, query)
  }
}
