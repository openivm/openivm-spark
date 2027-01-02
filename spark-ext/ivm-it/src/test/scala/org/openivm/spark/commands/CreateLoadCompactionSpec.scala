package org.openivm.spark.commands

import org.apache.spark.sql.delta.ColdAutoCompactStats
import org.openivm.spark.common.{DeltaTableVersion, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** The test build turns `spark.openivm.delta.autoCompact` off and pins Delta's
  * session switch to false. This suite restores the shipped behaviour: the
  * view's table carries the property and the session leaves the decision to it.
  */
class CreateLoadCompactionSpec extends IvmParitySpecBase("create-load-compaction") with CdfMode {
  private val Property = "delta.autoOptimize.autoCompact"
  private val Enabled  = "spark.databricks.delta.autoCompact.enabled"
  private val Trigger  = "spark.databricks.delta.autoCompact.minNumFiles"

  override protected def extraSparkConf: Map[String, String] = Map("spark.openivm.delta.autoCompact" -> "true")

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.conf.unset(Enabled)
  }

  private def operations(table: String): Seq[String] =
    sql(s"DESCRIBE HISTORY $table").select("operation").collect().map(_.getString(0)).toSeq

  private def files(table: String): Long =
    sql(s"DESCRIBE DETAIL $table").select("numFiles").head().getLong(0)

  it("keeps explicit compaction disabled when creating and replacing a view") {
    sql("CREATE TABLE load_compact_off_src(k INT) USING DELTA")
    sql("INSERT INTO load_compact_off_src VALUES (1), (2)")
    val view    = "load_compact_off_mv"
    val query   = "SELECT k FROM load_compact_off_src"
    val options = s"TBLPROPERTIES ('$Property' = 'false')"
    for (verb <- Seq("CREATE", "CREATE OR REPLACE")) {
      sql(s"$verb MATERIALIZED VIEW $view $options AS $query")
      DeltaTableVersion.requireSnapshot(spark, mvDataLocation(view)).metadata.configuration(Property) shouldBe "false"
    }
    sql("INSERT INTO load_compact_off_src VALUES (3)")
    refreshMv(view)
    operations(s"delta.`${mvDataLocation(view)}`") should not contain "OPTIMIZE"
    assertMvCorrect(view, query)
  }

  it("applies the declared compaction setting once when adopting a publication destination") {
    val view  = "load_compact_pub_mv"
    val out   = "load_compact_pub_out"
    val query = "SELECT k FROM load_compact_pub_src"
    sql("CREATE TABLE load_compact_pub_src(k INT) USING DELTA")
    sql("INSERT INTO load_compact_pub_src VALUES (1), (2)")
    sql(s"CREATE TABLE $out USING DELTA TBLPROPERTIES ('$Property' = 'true') AS $query")
    def head  = DeltaTableVersion.registeredDeltaLogOption(spark, out).get.update()
    val stamp = s"${head.metadata.id}@${head.version}"
    val ddl = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES (" +
      s"'openivm.publish.table'='$out', 'openivm.publish.takeover'='$stamp', '$Property'='false') AS $query"
    sql(ddl)
    head.metadata.configuration(Property) shouldBe "false"
    sql(s"ALTER TABLE $out SET TBLPROPERTIES ('$Property'='true')")
    sql(ddl)
    sql("INSERT INTO load_compact_pub_src VALUES (3)")
    refreshMv(view)
    head.metadata.configuration(Property) shouldBe "true"
    assertMvCorrect(out, query)
  }

  it("writes the initial load once and compacts later under the table's own threshold") {
    sql("CREATE TABLE load_inputs(tag STRING, n INT) USING DELTA")
    sql("INSERT INTO load_inputs VALUES ('a',1),('b',2),('c',3)")
    val query = Seq.fill(6)("SELECT tag, n FROM load_inputs").mkString(" UNION ALL ")

    // Delta compacts whatever the first commit to a new table wrote.
    sql(s"CREATE TABLE load_plain USING DELTA TBLPROPERTIES ('$Property' = 'true') AS $query")
    operations("load_plain") should contain("OPTIMIZE")
    files("load_plain") shouldBe 1L

    sql(s"CREATE MATERIALIZED VIEW load_view AS $query")
    val data = s"delta.`${mvDataLocation("load_view")}`"
    sql(s"SHOW TBLPROPERTIES $data").collect().map(r => r.getString(0) -> r.getString(1)).toMap.get(Property) shouldBe
      Some("true")
    operations(data) should not contain "OPTIMIZE"
    files(data) shouldBe 6L
    spark.conf.getOption(Enabled) shouldBe None
    assertMvCorrect("load_view", query)

    // The next commit does not compact the load either.
    sql("INSERT INTO load_inputs VALUES ('d',4)")
    refreshMv("load_view")
    operations(data) should not contain "OPTIMIZE"
    assertMvCorrect("load_view", query)

    // The load's six files count towards the threshold with later ones.
    spark.conf.set(Trigger, "8")
    try {
      sql("INSERT INTO load_inputs VALUES ('e',5)")
      refreshMv("load_view")
    } finally spark.conf.unset(Trigger)
    operations(data) should contain("OPTIMIZE")
    assertMvCorrect("load_view", query)
  }

  it("counts each of the load's small files once towards the threshold") {
    val sources = (1 to 6).map(i => s"once_in$i")
    sources.foreach { source =>
      sql(s"CREATE TABLE $source(tag STRING, n INT) USING DELTA")
      sql(s"INSERT INTO $source VALUES ('a',1)")
    }
    val query = sources.map(source => s"SELECT tag, n FROM $source").mkString(" UNION ALL ")
    sql(s"CREATE MATERIALIZED VIEW once_view AS $query")
    val data = s"delta.`${mvDataLocation("once_view")}`"
    files(data) shouldBe 6L

    // Each refresh appends one file: the seventh stays under the threshold, the eighth reaches it.
    spark.conf.set(Trigger, "8")
    try {
      sql("INSERT INTO once_in1 VALUES ('b',2)")
      refreshMv("once_view")
      operations(data) should not contain "OPTIMIZE"
      files(data) shouldBe 7L
      sql("INSERT INTO once_in2 VALUES ('c',3)")
      refreshMv("once_view")
    } finally spark.conf.unset(Trigger)
    operations(data) should contain("OPTIMIZE")
    files(data) shouldBe 1L
    assertMvCorrect("once_view", query)
  }

  Seq(false, true).foreach { partitioned =>
    it(s"honours the file threshold after losing the driver's compaction counts (partitioned=$partitioned)") {
      val input = s"cold_input_$partitioned"
      val view  = s"cold_view_$partitioned"
      val layout =
        if (partitioned) "USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') PARTITIONED BY (k)" else ""
      val query = s"SELECT k, n FROM $input"
      sql(s"CREATE TABLE $input(k INT, n INT) USING DELTA")
      sql(s"INSERT INTO $input VALUES (1, 1), (2, 1)")
      sql(s"CREATE MATERIALIZED VIEW $view $layout REFRESH POLICY INCREMENTAL STRICT AS $query")
      val data       = s"delta.`${mvDataLocation(view)}`"
      val initial    = operations(data).count(_ == "OPTIMIZE")
      val partitions = if (partitioned) 2L else 1L
      files(data) shouldBe partitions
      spark.conf.set(Trigger, "3")
      try {
        def append(n: Int): Unit = {
          sql(s"INSERT INTO $input VALUES (1, $n)")
          refreshMv(view)
          assertMvCorrect(view, query)
        }
        ColdAutoCompactStats.reset(spark)
        append(2)
        operations(data).count(_ == "OPTIMIZE") shouldBe initial
        files(data) shouldBe partitions + 1L
        ColdAutoCompactStats.reset(spark)
        append(3)
        operations(data).count(_ == "OPTIMIZE") shouldBe initial + 1
        files(data) shouldBe partitions
        append(4)
        operations(data).count(_ == "OPTIMIZE") shouldBe initial + 1
        files(data) shouldBe partitions + 1L
      } finally spark.conf.unset(Trigger)
    }
  }

  it("does not rewrite a load of many small files at the first refresh") {
    val sources = (1 to 6).map(i => s"many_in$i")
    sources.foreach { source =>
      sql(s"CREATE TABLE $source(tag STRING, n INT) USING DELTA")
      sql(s"INSERT INTO $source VALUES ('a',1)")
    }
    val query = sources.map(source => s"SELECT tag, n FROM $source").mkString(" UNION ALL ")
    // The load alone reaches the threshold of six but counts as three files; each refresh adds one.
    spark.conf.set(Trigger, "6")
    try {
      sql(s"CREATE MATERIALIZED VIEW many_view AS $query")
      val data = s"delta.`${mvDataLocation("many_view")}`"
      files(data) shouldBe 6L
      (1 to 2).foreach { i =>
        sql(s"INSERT INTO many_in$i VALUES ('b',$i)")
        refreshMv("many_view")
        operations(data) should not contain "OPTIMIZE"
        files(data) shouldBe 6L + i
      }
      sql("INSERT INTO many_in3 VALUES ('b',3)")
      refreshMv("many_view")
      operations(data) should contain("OPTIMIZE")
      files(data) shouldBe 1L
    } finally spark.conf.unset(Trigger)
    assertMvCorrect("many_view", query)
  }

  it("compacts tiny refresh files without rewriting medium files from the load") {
    val query = "SELECT id, payload FROM medium_inputs"
    val limit = "spark.databricks.delta.autoCompact.minFileSize"
    val settings = Map(
      "spark.databricks.delta.autoCompact.maxFileSize" -> "1048576",
      "spark.sql.files.maxRecordsPerFile"              -> "4000",
      "spark.sql.files.openCostInBytes"                -> "1",
      "spark.sql.files.minPartitionNum"                -> "6",
      Trigger                                          -> "3"
    )
    MvCommandHelper.withSessionConf(spark, settings) {
      sql(
        "CREATE TABLE medium_inputs USING DELTA AS " +
          "SELECT id, sha2(CAST(id AS STRING), 256) AS payload FROM range(0, 24000, 1, 6)"
      )
      sql(s"CREATE MATERIALIZED VIEW medium_view REFRESH POLICY INCREMENTAL STRICT AS $query")
      val log     = DeltaTableVersion.deltaLogOption(spark, mvDataLocation("medium_view")).get
      val initial = log.update().allFiles.collect().toSeq
      initial.size should be >= 6
      initial.foreach { file =>
        file.size should be > 65536L
        file.size should be < 524288L
      }
      val data = s"delta.`${mvDataLocation("medium_view")}`"
      operations(data) should not contain "OPTIMIZE"
      val callerLimit = spark.conf.getOption(limit)
      MvCommandHelper.withSessionConf(spark, Map("spark.sql.files.maxRecordsPerFile" -> "0")) {
        (1 to 3).foreach { i =>
          sql(s"INSERT INTO medium_inputs VALUES (${24000 + i}, 'tiny')")
          refreshMv("medium_view")
          spark.conf.getOption(limit) shouldBe callerLimit
        }
      }
      operations(data) should contain("OPTIMIZE")
      val after = log.update().allFiles.collect().toSeq
      after.map(_.path).toSet should contain allElementsOf initial.map(_.path)
      after.size should be < (initial.size + 3)
      assertMvCorrect("medium_view", query)
    }
  }

  it("appends a small change as one file, so the load's files stay under the threshold") {
    sql("CREATE TABLE append_facts(id BIGINT, code STRING) USING DELTA")
    sql("CREATE TABLE append_codes(code STRING, label STRING) USING DELTA")
    sql("INSERT INTO append_codes SELECT concat('c', id), concat('label ', id) FROM range(40)")
    sql("INSERT INTO append_facts VALUES (0, 'c0')")
    val query = "SELECT f.id, f.code, c.label FROM append_facts f JOIN append_codes c ON f.code = c.code"
    sql(s"CREATE MATERIALIZED VIEW append_view AS $query")
    val data   = s"delta.`${mvDataLocation("append_view")}`"
    val loaded = files(data)

    // A hundred rows, each twice, whose join leaves them in eight partitions.
    sql("INSERT INTO append_facts SELECT id DIV 2, concat('c', (id DIV 2) % 40) FROM range(2, 202, 1, 20)")
    val settings = Map(
      "spark.sql.shuffle.partitions"                  -> "8",
      "spark.sql.adaptive.coalescePartitions.enabled" -> "false",
      Trigger                                         -> (loaded + 4L).toString
    )
    val previous = settings.keys.map(key => key -> spark.conf.getOption(key)).toList
    settings.foreach { case (key, value) => spark.conf.set(key, value) }
    try refreshMv("append_view")
    finally
      previous.foreach {
        case (key, Some(value)) => spark.conf.set(key, value)
        case (key, None)        => spark.conf.unset(key)
      }
    operations(data) should not contain "OPTIMIZE"
    files(data) shouldBe loaded + 1L
    assertMvCorrect("append_view", query)
  }

  it("compacts a projected clock at CREATE so its first tick still advances one version") {
    sql("CREATE TABLE clock_inputs USING DELTA AS SELECT id, id % 40 AS k FROM range(0, 100, 1, 4)")
    val query = """SELECT k, id, current_timestamp() AS placed
                  |FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY id) AS rn FROM clock_inputs) t
                  |WHERE rn = 1""".stripMargin
    // Keep several load files even for this tiny input.
    val settings = Map(
      "spark.sql.shuffle.partitions"                  -> "4",
      "spark.sql.files.openCostInBytes"               -> "1",
      "spark.sql.files.minPartitionNum"               -> "4",
      "spark.sql.adaptive.coalescePartitions.enabled" -> "false",
      Trigger                                         -> "2"
    )
    MvCommandHelper.withSessionConf(spark, settings) {
      // The table keeps Delta's own write layout, so the load still has several files.
      sql(
        "CREATE MATERIALIZED VIEW clock_view TBLPROPERTIES ('delta.autoOptimize.optimizeWrite' = 'false') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
      val data = s"delta.`${mvDataLocation("clock_view")}`"
      operations(data) should contain("OPTIMIZE")
      val start = mvDataVersion("clock_view")
      refreshMv("clock_view")
      mvDataVersion("clock_view") shouldBe start + 1
      val id = spark.sessionState.sqlParser.parseTableIdentifier("clock_view")
      MvCatalog.lookup(spark, id).get.properties should contain key ForwardedClock.Property
    }
  }

  it("keeps a projected clock's first tick to one version when its load is written by its bytes") {
    sql("CREATE TABLE sized_clock_inputs USING DELTA AS SELECT id, id % 40 AS k FROM range(0, 100, 1, 4)")
    val query = """SELECT k, id, current_timestamp() AS placed
                  |FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY id) AS rn FROM sized_clock_inputs) t
                  |WHERE rn = 1""".stripMargin
    val settings = Map(
      "spark.sql.shuffle.partitions"                  -> "4",
      "spark.sql.files.openCostInBytes"               -> "1",
      "spark.sql.files.minPartitionNum"               -> "4",
      "spark.sql.adaptive.coalescePartitions.enabled" -> "false",
      Trigger                                         -> "2"
    )
    MvCommandHelper.withSessionConf(spark, settings) {
      sql(s"CREATE MATERIALIZED VIEW sized_clock_view REFRESH POLICY INCREMENTAL STRICT AS $query")
      val data = s"delta.`${mvDataLocation("sized_clock_view")}`"
      operations(data) should not contain "OPTIMIZE"
      files(data) shouldBe 1L
      val start = mvDataVersion("sized_clock_view")
      refreshMv("sized_clock_view")
      mvDataVersion("sized_clock_view") shouldBe start + 1
      val id = spark.sessionState.sqlParser.parseTableIdentifier("sized_clock_view")
      MvCatalog.lookup(spark, id).get.properties should contain key ForwardedClock.Property
    }
  }

  it("leaves optimized write to the caller for full native loads and keyed overwrites") {
    val session = spark.newSession()
    session.conf.set("spark.sql.shuffle.partitions", "4")
    val plan     = session.range(4).queryExecution.analyzed
    val ordinary = WriteSizing.optimizedWrite(session)
    def check(expected: Map[String, String]): Unit = {
      WriteSizing.sliceConf(session) shouldBe expected
      WriteSizing.loadConf(session, Map.empty, plan) shouldBe expected
    }
    session.conf.set("spark.native.enabled", "true")
    session.conf.set("spark.gluten.enabled", "false")
    check(ordinary)
    session.conf.set("spark.gluten.enabled", "true")
    check(Map.empty)
    session.conf.set("spark.gluten.sql.columnar.scanOnly", "true")
    check(ordinary)
    session.conf.set("spark.gluten.sql.columnar.scanOnly", "false")
    check(Map.empty)
    session.conf.set("spark.native.enabled", "false")
    check(ordinary)
  }

  it("shuffles a load to size its files only where its rows are few for the files it would write") {
    sql(
      "CREATE TABLE large_in USING DELTA AS SELECT id, id % 40 AS k, sha2(CAST(id AS STRING), 256) AS v FROM range(0, 20000, 1, 4)"
    )
    sql("CREATE TABLE names_in USING DELTA AS SELECT id AS k, CONCAT('n', id) AS name FROM range(0, 40, 1, 1)")
    val settings = Map(
      "spark.sql.shuffle.partitions"                   -> "4",
      "spark.sql.files.openCostInBytes"                -> "1",
      "spark.sql.files.minPartitionNum"                -> "4",
      "spark.databricks.delta.autoCompact.maxFileSize" -> "65536"
    )
    val large = Map(
      "large_copy" -> "SELECT id, k, v FROM large_in",
      "large_join" -> "SELECT id, name, v FROM large_in JOIN names_in USING (k)"
    )
    val small = Map(
      "small_filter" -> "SELECT id, k, v FROM large_in WHERE id < 10",
      "small_sum"    -> "SELECT k, COUNT(*) AS n FROM large_in GROUP BY k",
      "small_copy"   -> "SELECT k, name FROM names_in"
    )
    def sizing(query: String) =
      WriteSizing.loadConf(spark, Map.empty, spark.sql(query).queryExecution.analyzed)
    MvCommandHelper.withSessionConf(spark, settings) {
      sizing("WITH src AS (SELECT * FROM large_in), copy AS (SELECT * FROM src) SELECT * FROM copy") shouldBe empty
      sizing("WITH src AS (SELECT * FROM large_in) SELECT k, COUNT(*) FROM src GROUP BY k") should not be empty
      large.foreach { case (view, query) => withClue(s"$view: ")(sizing(query) shouldBe empty) }
      small.foreach { case (view, query) => withClue(s"$view: ")(sizing(query) should not be empty) }
      (large ++ small).foreach { case (view, query) =>
        sql(s"CREATE MATERIALIZED VIEW $view AS $query")
        val written = files(s"delta.`${mvDataLocation(view)}`")
        withClue(s"$view wrote $written files: ")((written > 1L) shouldBe large.contains(view))
        assertMvCorrect(view, query)
      }
    }
  }

  it("seals a partitioned NOT NULL append before auto-compaction can replace its files") {
    sql("CREATE TABLE clc_regions(id BIGINT, region STRING) USING DELTA")
    sql("INSERT INTO clc_regions SELECT id, 'a' FROM range(51)")
    val query = "SELECT id, region FROM clc_regions"
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.files.maxRecordsPerFile" -> "1")) {
      sql(
        s"""CREATE MATERIALIZED VIEW clc_required USING DELTA
           |TBLPROPERTIES ('${MvColumnContract.Property}'='["id"]') PARTITIONED BY (region)
           |REFRESH POLICY INCREMENTAL STRICT AS $query""".stripMargin
      )
    }
    operations(s"delta.`${mvDataLocation("clc_required")}`") should not contain "OPTIMIZE"
    assertMvCorrect("clc_required", query)
  }

  it("leaves the session's own compaction setting alone") {
    sql("CREATE TABLE pinned_inputs(tag STRING, n INT) USING DELTA")
    sql("INSERT INTO pinned_inputs VALUES ('a',1),('b',2),('c',3)")
    val query = Seq.fill(6)("SELECT tag, n FROM pinned_inputs").mkString(" UNION ALL ")
    spark.conf.set(Enabled, "true")
    try {
      sql(s"CREATE MATERIALIZED VIEW pinned_view AS $query")
      spark.conf.getOption(Enabled) shouldBe Some("true")
    } finally spark.conf.unset(Enabled)
    operations(s"delta.`${mvDataLocation("pinned_view")}`") should contain("OPTIMIZE")
    assertMvCorrect("pinned_view", query)
  }
}
