package org.openivm.spark.commands

import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.actions.{AddFile, RemoveFile}
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, MvMetadata, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class PublishedTableCdfSpec extends IvmParitySpecBase("published-table") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.databricks.delta.stats.collect"                   -> "true",
    DeltaSQLConf.DELETION_VECTORS_USE_METADATA_ROW_INDEX.key -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                     -> "false"
  )
  private def head(table: String): Snapshot = DeltaTableVersion.registeredDeltaLogOption(spark, table).get.update()
  private def meta(view: String): MvMetadata =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
  private def guard(table: String): String = { val s = head(table); s"${s.metadata.id}@${s.version}" }
  private def publish(name: String, table: String, query: String, options: String = ""): String =
    s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('openivm.publish.table'='$table'$options) REFRESH POLICY INCREMENTAL STRICT AS $query"
  private def adopt(name: String, table: String, query: String): String =
    publish(name, table, query, s",'openivm.publish.takeover'='${guard(table)}'")

  it("applies a stable publication feed and full-table WRITE to a STRICT grouped reader") {
    val src       = "pub727_events"
    val out       = "pub727_days"
    val publisher = "pub727_publisher"
    val reader    = "pub727_reader"
    val cdf       = "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    sql(s"CREATE TABLE $src (day DATE, v INT) USING DELTA $cdf")
    sql(s"INSERT INTO $src VALUES (DATE '2024-01-01', 2), (DATE '2024-01-01', 2)")
    val projected = s"SELECT day, v FROM $src"
    sql(s"CREATE TABLE $out USING DELTA $cdf AS $projected")
    sql(adopt(publisher, out, projected))
    val body = s"SELECT day, SUM(v) AS total FROM $out GROUP BY day"
    sql(s"CREATE MATERIALIZED VIEW $reader REFRESH POLICY INCREMENTAL STRICT AS $body")
    def consume(): Unit = {
      refreshMv(reader)
      assertMvCorrect(reader, body)
    }
    val baseline = mvDataVersion(reader)
    refreshMv(publisher)
    consume()
    mvDataVersion(reader) shouldBe baseline
    Seq(
      s"INSERT INTO $src VALUES (DATE '2024-01-02', 4)",
      s"UPDATE $src SET v=7 WHERE day=DATE '2024-01-01'",
      s"DELETE FROM $src WHERE day=DATE '2024-01-02'"
    ).foreach { statement =>
      sql(statement)
      refreshMv(publisher)
      consume()
    }
    sql(s"DROP MATERIALIZED VIEW $publisher")
    sql(s"INSERT OVERWRITE TABLE $out VALUES (DATE '2024-01-03', 6), (DATE '2024-01-03', 6)")
    consume()
    val version = mvDataVersion(reader)
    sql(s"DROP TABLE $out")
    sql(s"CREATE TABLE $out (day DATE, v INT) USING DELTA $cdf")
    intercept[Exception](refreshMv(reader)).getMessage should include("INCREMENTAL STRICT")
    mvDataVersion(reader) shouldBe version
    assertMvCorrect(reader, "SELECT DATE '2024-01-03' AS day, 12L AS total")
  }

  it("reads the verified overwrite feed for a STRICT projection but refuses a partially covered range") {
    val src  = "pub727_daily"
    val mv   = "pub727_projected"
    val body = s"SELECT day, events FROM $src"
    val hash = "0123456789abcdef0123456789abcdef"
    sql(
      s"CREATE TABLE $src (day DATE, events INT, run_id STRING) USING DELTA " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    sql(s"INSERT INTO $src SELECT DATE '2024-01-01', 1, 'first' FROM range(2)")
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $body"
    )
    sql(
      s"INSERT OVERWRITE TABLE $src VALUES (DATE '2024-01-01',1,'second'), " +
        "(DATE '2024-01-01',1,'second'), (DATE '2024-01-02',2,'second')"
    )
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(mv, body)
    val before = mvDataVersion(mv)
    sql(s"ALTER TABLE $src SET TBLPROPERTIES ('delta.enableChangeDataFeed'='false')")
    sql(s"INSERT OVERWRITE TABLE $src VALUES (DATE '2024-01-03',3,'third')")
    sql(s"ALTER TABLE $src SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql(s"INSERT INTO $src VALUES (DATE '2024-01-04',4,'fourth')")
    intercept[Exception](refreshMv(mv)).getMessage should include("cdf_change_data_unavailable")
    mvDataVersion(mv) shouldBe before
    assertMvCorrect(
      mv,
      "SELECT * FROM VALUES (DATE '2024-01-01',1), (DATE '2024-01-01',1), " +
        "(DATE '2024-01-02',2) AS t(day,events)"
    )
  }

  it("#564 projects public rows, advances an idle receipt without files, and only appends the new rows") {
    sql("CREATE TABLE pub564_src(k INT,v STRING) USING DELTA")
    sql("INSERT INTO pub564_src VALUES (1,'a'),(2,NULL)")
    val query = "SELECT k,v FROM pub564_src"
    val out   = "pub564_copy"
    sql(publish("pub564_mv", out, query))
    assertMvCorrect(out, query)
    val start = head(out)
    refreshMv("pub564_mv")
    val idle = head(out)
    idle.version shouldBe start.version + 1
    idle.metadata.configuration("openivm.publication.refreshId") should not be start.metadata.configuration(
      "openivm.publication.refreshId"
    )
    idle.deltaLog.getChanges(idle.version, failOnDataLoss = true).next()._2.exists {
      case _: AddFile | _: RemoveFile => true
      case _                          => false
    } shouldBe false
    sql("INSERT INTO pub564_src VALUES (3,'b')")
    refreshMv("pub564_mv")
    val appended = head(out)
    appended.deltaLog
      .getChanges(appended.version, failOnDataLoss = true)
      .next()
      ._2
      .exists(_.isInstanceOf[RemoveFile]) shouldBe false
    assertMvCorrect(out, query)
    sql("UPDATE pub564_src SET v='x' WHERE k=2")
    refreshMv("pub564_mv")
    assertMvCorrect(out, query)
    sql("DELETE FROM pub564_src WHERE k=3")
    sql("REFRESH MATERIALIZED VIEW pub564_mv FULL")
    assertMvCorrect(out, query)
    head(out).metadata.id shouldBe start.metadata.id
  }

  it(
    "#177 adopts a grouped result without moving or rewriting it, and preserves the table through maintenance and DROP"
  ) {
    val out   = "pub177_prod"
    val view  = "pub177_internal"
    val query = "SELECT k, SUM(v) AS total FROM pub177_src GROUP BY k"
    sql("CREATE TABLE pub177_src(k INT,v INT) USING DELTA")
    sql("INSERT INTO pub177_src VALUES (1,4),(1,5),(2,3)")
    spark.sql(s"CREATE TABLE $out USING DELTA TBLPROPERTIES ('business.owner'='team') AS $query")
    val start = head(out)
    val files = spark.table(out).inputFiles.toSet
    val ddl   = adopt(view, out, query)
    sql(ddl)
    spark.table(out).inputFiles.toSet shouldBe files
    spark.table(out).columns.toList shouldBe List("k", "total")
    head(out).metadata.configuration("openivm.publication.originalVersion") shouldBe start.version.toString
    val first = guard(out)
    sql(ddl.replace("VIEW ", "VIEW IF NOT EXISTS "))
    guard(out) shouldBe first
    sql("INSERT INTO pub177_src VALUES (1,7),(3,8)")
    refreshMv(view)
    meta(view).refreshType should not be RefreshTypeCode.FullRefresh
    assertMvCorrect(out, query)
    sql(s"OPTIMIZE $out").collect()
    sql(s"VACUUM $out RETAIN 168 HOURS").collect()
    sql("DELETE FROM pub177_src WHERE k=2")
    refreshMv(view)
    assertMvCorrect(out, query)
    sql(s"DROP MATERIALIZED VIEW $view")
    head(out).metadata.id shouldBe start.metadata.id
    head(out).deltaLog.dataPath shouldBe start.deltaLog.dataPath
    head(out).metadata.configuration("business.owner") shouldBe "team"
    assertMvCorrect(out, query)
  }

  it(
    "#177 refuses duplicate-count drift, stale UUID/version, incompatible schema and implicit takeover without touching the original"
  ) {
    sql("CREATE TABLE pub177_badsrc(k INT) USING DELTA")
    sql("INSERT INTO pub177_badsrc VALUES (1),(1),(2)")
    val out   = "pub177_bad"
    val query = "SELECT k FROM pub177_badsrc"
    spark.sql(s"CREATE TABLE $out(k INT) USING DELTA")
    val stale = adopt("pub177_stale", out, query)
    sql(s"INSERT INTO $out VALUES (1),(2),(2)")
    val original = guard(out)
    Seq(
      stale                                                                         -> "UUID@version",
      publish("pub177_implicit", out, query)                                        -> "without an explicit takeover",
      adopt("pub177_type", out, "SELECT CAST(k AS BIGINT) AS k FROM pub177_badsrc") -> "schema mismatch",
      adopt("pub177_counts", out, query)                                            -> "row parity"
    ).foreach { case (ddl, reason) =>
      intercept[IllegalArgumentException](sql(ddl)).getMessage should include(reason)
      guard(out) shouldBe original
    }
    assertMvCorrect(out, "SELECT * FROM VALUES(1),(2),(2) AS t(k)")
  }

  it("#23 publishes a changed definition from a new generation and keeps the reader identity") {
    val out  = "pub23_copy"
    val view = "pub23_mv"
    sql("CREATE TABLE pub23_src(k INT,v INT) USING DELTA")
    sql("INSERT INTO pub23_src VALUES (1,1),(2,2)")
    val first = "SELECT k,v FROM pub23_src WHERE k=1"
    val next  = "SELECT k,v FROM pub23_src WHERE k>1"
    sql(publish(view, out, first))
    val before  = head(out)
    val old     = meta(view).properties(MvMetadata.TargetDeltaTableIdKey)
    val replace = publish(view, out, next).replace("CREATE MATERIALIZED", "CREATE OR REPLACE MATERIALIZED")
    intercept[IllegalStateException] {
      CommandConcurrencyInjection.withPublicationPoint(committed =>
        if (!committed) throw new IllegalStateException("stop handoff")
      )(sql(replace))
    }.getMessage should include("stop handoff")
    head(out).version shouldBe before.version
    assertMvCorrect(out, first)
    val staged = meta(view).properties(MvMetadata.TargetDeltaTableIdKey)
    sql(replace)
    meta(view).properties(MvMetadata.TargetDeltaTableIdKey) shouldBe staged
    head(out).metadata.id shouldBe before.metadata.id
    meta(view).properties(MvMetadata.TargetDeltaTableIdKey) should not be old
    assertMvCorrect(out, next)
    sql("INSERT INTO pub23_src VALUES (3,3)")
    refreshMv(view)
    assertMvCorrect(out, next)
  }

  it("#23 moves a stable Delta publication between two named generations and fences the old publisher") {
    val out = "pub23_public"
    sql("CREATE TABLE pub23_switch(k INT) USING DELTA")
    sql("INSERT INTO pub23_switch VALUES (1),(2)")
    val previous = "SELECT k FROM pub23_switch WHERE k=1"
    val next     = "SELECT k FROM pub23_switch WHERE k>1"
    sql(publish("pub23_old", out, previous))
    val owner = head(out).metadata.configuration("openivm.publication.generation")
    val start = head(out).metadata.id
    sql(publish("pub23_new", out, next, s",'openivm.publish.previous'='$owner@${guard(out)}'"))
    head(out).metadata.id shouldBe start
    assertMvCorrect(out, next)
    sql("INSERT INTO pub23_switch VALUES (3)")
    intercept[IllegalArgumentException](refreshMv("pub23_old")).getMessage should include("ownership differs")
    sql("DROP MATERIALIZED VIEW pub23_old")
    refreshMv("pub23_new")
    assertMvCorrect(out, next)
  }

  it("#177 conflicts with a path append between the parity proof and the metadata commit") {
    sql("CREATE TABLE pub177_txsrc(k INT) USING DELTA")
    sql("INSERT INTO pub177_txsrc VALUES (1)")
    val query = "SELECT k FROM pub177_txsrc"
    spark.sql(s"CREATE TABLE pub177_tx USING DELTA AS $query")
    val initial = head("pub177_tx")
    val ddl     = adopt("pub177_txmv", "pub177_tx", query)
    val writer  = spark.newSession()
    val error = intercept[Exception] {
      CommandConcurrencyInjection.withPublicationPoint(committed =>
        if (!committed) {
          writer.sql("SELECT 99 AS k").write.format("delta").mode("append").save(initial.deltaLog.dataPath.toString)
        }
      )(sql(ddl))
    }
    error.getMessage.toLowerCase should include("concurrent")
    val current = head("pub177_tx")
    current.version shouldBe initial.version + 1
    current.metadata.configuration shouldBe initial.metadata.configuration
    assertMvCorrect("pub177_tx", "SELECT * FROM VALUES(1),(99) AS t(k)")
  }

  it("#564 publishes only accepted rows for an input with skipChangeCommits") {
    sql("CREATE TABLE pub564_skip_src(k INT,v INT) USING DELTA")
    sql("INSERT INTO pub564_skip_src VALUES (1,10),(2,20)")
    val query = "SELECT k,v FROM pub564_skip_src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    val hash  = RetypeStopRestart.Hash
    val ddl = publish("pub564_skip_mv", "pub564_skip", query, s",'${MaterializedViewLifecycle.QueryHashKey}'='$hash'")
      .replace("VIEW ", "VIEW IF NOT EXISTS ")
    sql(ddl)
    sql("UPDATE pub564_skip_src SET v=90 WHERE k=1")
    sql("INSERT INTO pub564_skip_src VALUES (3,30)")
    sql(ddl)
    val receipt = sql(s"REFRESH MATERIALIZED VIEW pub564_skip_mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
    head("pub564_skip").metadata.configuration("openivm.publication.refreshId") shouldBe receipt.getString(4)
    val accepted = "SELECT * FROM VALUES(1,10),(2,20),(3,30) AS t(k,v)"
    assertMvCorrect("pub564_skip_mv", accepted)
    assertMvCorrect("pub564_skip", accepted)
  }

  it("#564 removes only the requested duplicate copies from a DV-enabled published table") {
    sql("CREATE TABLE pub564_dvsrc(k INT, v STRING) USING DELTA")
    sql("INSERT INTO pub564_dvsrc VALUES (1,'x'),(2,'x'),(3,'x'),(4,NULL)")
    val query = "SELECT v FROM pub564_dvsrc"
    spark.sql(
      s"CREATE TABLE pub564_dv USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='false','delta.enableDeletionVectors'='true') AS $query"
    )
    val initial = head("pub564_dv")
    initial.allFiles.collect().map(_.numPhysicalRecords).toList shouldBe List(Some(4L))
    sql(adopt("pub564_dvmv", "pub564_dv", query))
    Seq(1, 2).foreach { k =>
      sql(s"DELETE FROM pub564_dvsrc WHERE k=$k")
      refreshMv("pub564_dvmv")
      assertMvCorrect("pub564_dv", query)
      val current = head("pub564_dv")
      withClue(s"delete $k, ${current.metadata.configuration}, ${current.protocol}: ") {
        current.allFiles.collect().flatMap(f => Option(f.deletionVector).map(_.cardinality)).sum shouldBe k.toLong
      }
    }
  }

  it("#177 fences an independent writer before advancing the publisher") {
    sql("CREATE TABLE pub177_racesrc(k INT) USING DELTA")
    sql("INSERT INTO pub177_racesrc VALUES (1)")
    val query = "SELECT k FROM pub177_racesrc"
    spark.sql(s"CREATE TABLE pub177_race USING DELTA AS $query")
    sql(adopt("pub177_racemv", "pub177_race", query))
    val before = meta("pub177_racemv")
    sql("INSERT INTO pub177_racesrc VALUES (2)")
    spark.sql("INSERT INTO pub177_race VALUES (99)")
    intercept[IllegalArgumentException](refreshMv("pub177_racemv")).getMessage should include("outside OpenIVM")
    meta("pub177_racemv") shouldBe before
    assertMvCorrect("pub177_race", "SELECT * FROM VALUES(1),(99) AS t(k)")
  }
}
