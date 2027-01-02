package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{ChangeWatermark, DeltaTableVersion, FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class PublishedReaderOrderCdfSpec extends IvmParitySpecBase("published-reader-order") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true",
    FeatureGate.StateSyncAsyncEnabledKey        -> "false"
  )

  private val hash = "0123456789abcdef0123456789abcdef"
  private def meta(view: String): MvMetadata =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  private def publish(prefix: String, columns: String): Unit =
    sql(s"""CREATE MATERIALIZED VIEW ${prefix}_mv
           |TBLPROPERTIES ('openivm.publish.table'='${prefix}_out', 'openivm.publish.replace'='true')
           |REFRESH POLICY INCREMENTAL STRICT AS SELECT $columns FROM ${prefix}_src""".stripMargin)

  private def create(prefix: String, reader: String, query: String): Unit = {
    sql(s"CREATE TABLE ${prefix}_src(subscription_id INT, customer_id INT, priority INT, d DATE) USING DELTA")
    sql(s"INSERT INTO ${prefix}_src VALUES (1,10,20,current_date()),(1,20,10,current_date())")
    sql(
      s"CREATE TABLE ${prefix}_out USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') " +
        s"AS SELECT subscription_id,customer_id,priority,d FROM ${prefix}_src"
    )
    sql(s"""CREATE MATERIALIZED VIEW $reader TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')
           |REFRESH POLICY INCREMENTAL STRICT AS $query""".stripMargin)
    publish(prefix, "priority,customer_id,subscription_id,d")
  }

  private def refresh(reader: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $reader EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  Seq("noop_fast_exit", "cdf_net_zero_skip").foreach { outcome =>
    it(s"records the reordered publication with the accepted cursor on $outcome") {
      val prefix = s"pro_$outcome"
      val reader = s"${prefix}_reader"
      val body   = s"SELECT subscription_id,SUM(customer_id) AS total FROM ${prefix}_out GROUP BY subscription_id"
      create(prefix, reader, body)
      if (outcome == "noop_fast_exit")
        sql(s"ALTER TABLE ${prefix}_out UNSET TBLPROPERTIES ('openivm.publication.commit')")
      if (outcome == "cdf_net_zero_skip") {
        sql(s"INSERT INTO ${prefix}_src VALUES (2,30,5,current_date())")
        refreshMv(s"${prefix}_mv")
        sql(s"DELETE FROM ${prefix}_src WHERE subscription_id=2")
        refreshMv(s"${prefix}_mv")
      }
      val before = meta(reader)
      val end    = DeltaTableVersion.registeredDeltaLogOption(spark, s"${prefix}_out").get.update()
      refresh(reader) shouldBe outcome
      val after = meta(reader)
      after.sourceSchemaFingerprint should not be before.sourceSchemaFingerprint
      after.changeWatermarks(before.sourceTables.head) shouldBe ChangeWatermark.DeltaVersion(end.version)
      mvDataVersion(reader) shouldBe before.lastVersion
      assertMvCorrect(reader, body)
      sql(s"INSERT INTO ${prefix}_src VALUES (1,40,5,current_date())")
      refreshMv(s"${prefix}_mv")
      refresh(reader) shouldBe "incremental_executed"
      assertMvCorrect(reader, body)
    }
  }

  it("keeps a clocked named reader incremental across a reorder followed by new data") {
    val body =
      "SELECT subscription_id,SUM(customer_id) AS total FROM pro_clock_out WHERE d <= current_date() GROUP BY subscription_id"
    create("pro_clock", "pro_clock_reader", body)
    sql("INSERT INTO pro_clock_src VALUES (1,40,5,current_date())")
    refreshMv("pro_clock_mv")
    val before    = meta("pro_clock_reader")
    var committed = Option.empty[MvMetadata]
    CommandConcurrencyInjection.afterCatalogAdvance.withValue(Some(() => committed = Some(meta("pro_clock_reader")))) {
      refresh("pro_clock_reader") shouldBe "incremental_executed"
    }
    val cut = committed.get
    cut.changeWatermarks should not be before.changeWatermarks
    cut.sourceSchemaFingerprint should not be before.sourceSchemaFingerprint
    cut.sourceSchemaFingerprint shouldBe meta("pro_clock_reader").sourceSchemaFingerprint
    assertMvCorrect("pro_clock_reader", body)
    sql("INSERT INTO pro_clock_src VALUES (2,50,6,current_date())")
    refreshMv("pro_clock_mv")
    refresh("pro_clock_reader") shouldBe "incremental_executed"
    assertMvCorrect("pro_clock_reader", body)
  }

  it("refuses a quiet publication that moves a single positional read without changing its fingerprint") {
    val prefix = "pro_slot"
    val out    = s"${prefix}_out"
    sql(s"CREATE TABLE ${prefix}_src USING DELTA AS SELECT 1 AS k,9 AS v")
    sql(
      s"CREATE TABLE $out USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS SELECT * FROM ${prefix}_src"
    )
    val named = s"${prefix}_named"
    sql(s"CREATE MATERIALIZED VIEW $named REFRESH POLICY INCREMENTAL STRICT AS SELECT k FROM $out")
    val readers = Seq(
      "SELECT x FROM pro_slot_out AS t(x,y)",
      "SELECT x FROM (SELECT * FROM pro_slot_out) t(x,y)",
      "SELECT x FROM (SELECT 2 AS x,3 AS y UNION ALL SELECT * FROM pro_slot_out) u"
    ).zipWithIndex.map { case (query, i) =>
      val reader = s"${prefix}_reader_$i"
      sql(s"CREATE MATERIALIZED VIEW $reader REFRESH POLICY INCREMENTAL STRICT AS $query")
      assertMvCorrect(reader, query)
      reader -> meta(reader)
    }
    publish(prefix, "v,k")
    def checkReaders(): Unit = readers.foreach { case (reader, before) =>
      withClue(reader) {
        intercept[AnalysisException](refreshMv(reader)).getMessage should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
        meta(reader) shouldBe before
      }
    }
    checkReaders()
    sql(s"ALTER TABLE $out UNSET TBLPROPERTIES ('openivm.publication.commit')")
    checkReaders()
    refreshMv(named)
    assertMvCorrect(named, s"SELECT k FROM $out")
  }

  it("keeps named CTE and UNION readers incremental when a publication adds a middle column") {
    sql("CREATE TABLE pro_add_src USING DELTA AS SELECT 1 AS k,7 AS extra,9 AS v")
    sql(
      "CREATE TABLE pro_add_out USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS SELECT k,v FROM pro_add_src"
    )
    val readers = Seq(
      "pro_add_cte"   -> "WITH q AS (SELECT * FROM pro_add_out) SELECT k,v FROM q",
      "pro_add_union" -> "SELECT k,v FROM pro_add_out UNION ALL SELECT k,v FROM pro_add_out WHERE v > 5"
    )
    readers.foreach { case (reader, query) =>
      sql(s"""CREATE MATERIALIZED VIEW $reader TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')
             |REFRESH POLICY INCREMENTAL STRICT AS $query""".stripMargin)
    }
    sql("INSERT INTO pro_add_src VALUES (2,8,10)")
    publish("pro_add", "k,extra,v")
    readers.foreach { case (reader, query) =>
      withClue(reader) {
        refresh(reader) shouldBe "incremental_executed"
        assertMvCorrect(reader, query)
      }
    }
  }

  it("binds named joins and groups by Delta path across a published middle column") {
    sql("CREATE TABLE pro_join_src USING DELTA AS SELECT 1 AS k,7 AS extra,9 AS v")
    sql("CREATE TABLE pro_join_dim USING DELTA AS SELECT 1 AS k,0 AS extra UNION ALL SELECT 2,8")
    sql(
      "CREATE TABLE pro_join_out USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS SELECT k,v FROM pro_join_src"
    )
    val readers = Seq(
      "pro_join_direct" -> "WITH d AS (SELECT k FROM pro_join_dim) SELECT t.k,t.v FROM pro_join_out t JOIN d ON t.k=d.k",
      "pro_join_cte" -> "WITH q AS (SELECT * FROM pro_join_out) SELECT q.k,q.v FROM q JOIN pro_join_dim d ON q.k=d.k",
      "pro_join_sum" -> "WITH q AS (SELECT * FROM pro_join_out) SELECT k,SUM(v) AS total FROM q GROUP BY k"
    )
    readers.foreach { case (reader, query) =>
      sql(s"""CREATE MATERIALIZED VIEW $reader TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')
             |REFRESH POLICY INCREMENTAL STRICT AS $query""".stripMargin)
    }
    val log   = DeltaTableVersion.registeredDeltaLogOption(spark, "pro_join_out").get
    val start = log.update()
    sql("INSERT INTO pro_join_src VALUES (2,8,10)")
    publish("pro_join", "k,extra,v")
    val end     = log.update()
    val encoded = "__fabric_encoded__pro_7d1f.pro_join_out"
    val dim     = "default.pro_join_dim"
    val lookup  = DeltaTableVersion.registeredDeltaLogOption(spark, dim).get.update()
    def check(query: String): Unit =
      SourceFingerprint.requirePublicationOrder(
        spark,
        meta("pro_join_cte").copy(querySql = query),
        Map(encoded -> end.schema, dim                       -> lookup.schema),
        Map(encoded -> start.version, dim                    -> lookup.version),
        Map(encoded -> end, dim                              -> lookup),
        Map(encoded -> start.schema.fieldNames.toVector, dim -> lookup.schema.fieldNames.toVector)
      )
    val table = "spark_catalog.default.pro_join_out"
    intercept[AnalysisException](check(s"SELECT k,v FROM $table NATURAL JOIN pro_join_dim")).getMessage should include(
      "INCOMPATIBLE_VIEW_SCHEMA_CHANGE"
    )
    readers.foreach { case (reader, query) =>
      withClue(reader) {
        check(query.replace("pro_join_out", table))
        refresh(reader) shouldBe "incremental_executed"
        assertMvCorrect(reader, query)
      }
    }
  }

  it("keeps a named UNION incremental across a publication when two other inputs share a Delta path") {
    val shared = new java.io.File(warehouseDir, "pro_alias_shared").getAbsolutePath
    sql(s"CREATE TABLE pro_alias_a(k INT,v INT) USING DELTA LOCATION '$shared'")
    sql(s"CREATE TABLE pro_alias_b USING DELTA LOCATION '$shared'")
    sql("INSERT INTO pro_alias_a VALUES (3,11)")
    sql("CREATE TABLE pro_alias_src USING DELTA AS SELECT 1 AS k,7 AS extra,9 AS v")
    sql(
      "CREATE TABLE pro_alias_out USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS SELECT k,v FROM pro_alias_src"
    )
    val query =
      "SELECT k,v FROM pro_alias_out UNION ALL SELECT k,v FROM pro_alias_a UNION ALL SELECT k,v FROM pro_alias_b"
    val reader = "pro_alias_reader"
    sql(s"""CREATE MATERIALIZED VIEW $reader TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')
           |REFRESH POLICY INCREMENTAL STRICT AS $query""".stripMargin)
    val before = meta(reader)
    val logs =
      before.sourceTables.map(name => name -> DeltaTableVersion.registeredDeltaLogOption(spark, name).get).toMap
    val starts = logs.map { case (name, log) => name -> log.update() }
    sql("INSERT INTO pro_alias_a VALUES (4,12)")
    sql("INSERT INTO pro_alias_src VALUES (2,8,10)")
    publish("pro_alias", "k,extra,v")
    val ends    = logs.map { case (name, log) => name -> log.update() }
    val cursors = starts.map { case (name, snapshot) => name -> snapshot.version }
    val alias   = before.sourceTables.find(_.endsWith(".pro_alias_b")).get
    intercept[AnalysisException] {
      SourceFingerprint.requirePublicationOrder(
        spark,
        before,
        ends.map { case (name, end) => name -> end.schema },
        cursors.updated(alias, ends(alias).version),
        ends,
        starts.map { case (name, start) => name -> start.schema.fieldNames.toVector }
      )
    }.getMessage should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
    refresh(reader) shouldBe "incremental_executed"
    assertMvCorrect(reader, query)
  }

  it("keeps a named CTE incremental after an ordinary source gains an unread leading column") {
    sql("CREATE TABLE pro_ordinary USING DELTA AS SELECT 1 AS k,9 AS v")
    val body = "WITH q AS (SELECT k FROM pro_ordinary) SELECT k FROM q"
    sql(s"CREATE MATERIALIZED VIEW pro_ordinary_reader REFRESH POLICY INCREMENTAL STRICT AS $body")
    sql("ALTER TABLE pro_ordinary ADD COLUMNS (extra INT FIRST)")
    refreshMv("pro_ordinary_reader")
    sql("INSERT INTO pro_ordinary VALUES (7,2,8)")
    refreshMv("pro_ordinary_reader")
    assertMvCorrect("pro_ordinary_reader", body)
  }

  it("refuses a positional Delta subscription after the publication receipt is removed") {
    sql("CREATE TABLE pro_skip_src USING DELTA AS SELECT 1 AS k,9 AS v")
    sql(
      "CREATE TABLE pro_skip_out USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS SELECT * FROM pro_skip_src"
    )
    val options = "WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"
    sql(
      s"CREATE MATERIALIZED VIEW pro_skip_reader REFRESH POLICY INCREMENTAL STRICT AS SELECT x FROM (SELECT * FROM pro_skip_out $options) t(x,y)"
    )
    val before = meta("pro_skip_reader")
    publish("pro_skip", "v,k")
    sql("ALTER TABLE pro_skip_out UNSET TBLPROPERTIES ('openivm.publication.commit')")
    intercept[AnalysisException](refreshMv("pro_skip_reader")).getMessage should include(
      "INCOMPATIBLE_VIEW_SCHEMA_CHANGE"
    )
    meta("pro_skip_reader") shouldBe before
    assertMvCorrect("pro_skip_reader", "SELECT 1 AS x")
  }

  it("refuses a quiet reorder that changes the STRUCT(*) ranking in int_subscription_customer_current") {
    val reader = "pro_int_subscription_customer_current"
    val body = """SELECT subscription_id,customer_id FROM (
                 |  SELECT subscription_id,customer_id,
                 |    ROW_NUMBER() OVER (PARTITION BY subscription_id ORDER BY d DESC, STRUCT(*)) AS rn
                 |  FROM pro_rank_out
                 |) ranked WHERE rn=1""".stripMargin
    create("pro_rank", reader, body)
    val before = meta(reader)
    intercept[AnalysisException](refresh(reader)).getMessage should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
    meta(reader) shouldBe before
    assertMvCorrect(reader, "SELECT 1 AS subscription_id,10 AS customer_id")
    assertMvCorrect("pro_rank_out", "SELECT priority,customer_id,subscription_id,d FROM pro_rank_src")
  }
}
