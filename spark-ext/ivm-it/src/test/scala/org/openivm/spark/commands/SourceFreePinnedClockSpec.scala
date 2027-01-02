package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, lit}
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class SourceFreePinnedClockSpec extends IvmParitySpecBase("source-free-pinned-clock") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.evaluationClock.instant"       -> "application",
    FeatureGate.ProfileRefreshKey                 -> "true",
    FeatureGate.StateSyncAsyncEnabledKey          -> "false",
    "spark.sql.session.timeZone"                  -> "UTC",
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  private val hash    = "173e09165ca648f4a0816d22ce0b097c"
  private val literal = "SELECT CAST(1 AS BIGINT) AS k, CURRENT_TIMESTAMP() AS at_time"
  private val values =
    "SELECT k, CURRENT_TIMESTAMP() AS at_time FROM VALUES (CAST(2 AS BIGINT)), (2), (NULL) AS v(k)"
  private val inline = "SELECT * FROM VALUES (CAST(1 AS BIGINT), CURRENT_TIMESTAMP()), " +
    "(NULL, CURRENT_TIMESTAMP()) AS v(k, at_time)"
  private val bodies = Seq(
    "literal" -> literal,
    "values"  -> values,
    "union"   -> s"$literal UNION ALL $values UNION ALL $inline UNION ALL $literal",
    "range"   -> "SELECT id AS k, CURRENT_TIMESTAMP() AS at_time FROM range(3)",
    "inline"  -> inline
  )

  private def same(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def checkFeed(name: String, version: Long, before: String, after: String): Unit = {
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version)
      .option("endingVersion", version)
      .load(mvDataLocation(name))
    val old     = spark.sql(before)
    val fresh   = spark.sql(after)
    val columns = fresh.columns.toIndexedSeq.map(col) :+ col("_change_type")
    val expected = old
      .exceptAll(fresh)
      .withColumn("_change_type", lit("delete"))
      .unionByName(fresh.exceptAll(old).withColumn("_change_type", lit("insert")))
    same(changes.select(columns: _*), expected)
  }

  it("refuses unsupported exact source-free clock layouts on CREATE, dry runs and ALTER to STRICT") {
    val name = "sfpc_exact_layout"
    val at   = java.time.Instant.ofEpochMilli(spark.sparkContext.startTime).toString
    val query = "SELECT 7 AS k, 1 AS p UNION ALL " +
      s"SELECT 7 AS k, 1 AS p WHERE CURRENT_TIMESTAMP() = TIMESTAMP '$at'"
    val message = "exact source-free clock changes"
    val id      = spark.sessionState.sqlParser.parseTableIdentifier(name)
    val create  = s"CREATE MATERIALIZED VIEW $name CLUSTER BY (k) REFRESH POLICY INCREMENTAL"
    val strict  = s"$create STRICT"
    intercept[IllegalArgumentException](sql(s"$strict AS $query").collect()).getMessage should include(message)
    val explicitFeature = strict.replace("CLUSTER BY (k)", "TBLPROPERTIES ('delta.feature.domainMetadata'='supported')")
    intercept[IllegalArgumentException](sql(s"$explicitFeature AS $query").collect()).getMessage should include(message)
    MvCatalog.lookup(spark, id) shouldBe None

    val mapper  = new ObjectMapper()
    val explain = sql(s"EXPLAIN $strict AS $query").head()
    mapper.readTree(explain.getString(0)).path("eligible").asBoolean(true) shouldBe false
    explain.getString(1) should include(message)
    spark.conf.set(FeatureGate.ValidateOnlyKey, "true")
    try {
      val partitioned = strict.replace("CLUSTER BY (k)", "PARTITIONED BY (p)")
      val validated   = sql(s"$partitioned VALIDATE ONLY AS $query").head()
      mapper.readTree(validated.getString(0)).path("eligible").asBoolean(true) shouldBe false
      validated.getString(1) should include(message)
    } finally spark.conf.unset(FeatureGate.ValidateOnlyKey)

    sql(s"$create AS $query").collect()
    val before = MvCatalog.lookup(spark, id).get
    intercept[IllegalArgumentException] {
      sql(s"ALTER MATERIALIZED VIEW $name SET REFRESH POLICY INCREMENTAL STRICT").collect()
    }.getMessage should include(message)
    MvCatalog.lookup(spark, id).get shouldBe before
    mvDataVersion(name) shouldBe before.lastVersion
  }

  bodies.foreach { case (kind, query) =>
    it(s"maintains $kind rows at the application clock across a cold restart and feeds a dependent view") {
      val parent                   = s"sfpc_${kind}_mv"
      val child                    = s"sfpc_${kind}_child"
      def at(millis: Long): String = query.replace("CURRENT_TIMESTAMP()", s"timestamp_millis($millis)")
      def grouped(input: String): String =
        s"SELECT k, at_time, COUNT(*) AS copies FROM ($input) GROUP BY k, at_time"
      val beforeClock = spark.sparkContext.startTime
      sql(
        s"CREATE MATERIALIZED VIEW $parent REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
      val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(parent)).get
      meta.sourceTables shouldBe empty
      meta.refreshTypeName shouldBe "CLOCK_WINDOW_RECOMPUTE"
      sql(
        s"CREATE MATERIALIZED VIEW $child TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS ${grouped(s"SELECT * FROM $parent")}"
      ).collect()
      assertMvCorrect(parent, at(beforeClock))
      assertMvCorrect(child, grouped(at(beforeClock)))
      val parentVersion = mvDataVersion(parent)
      val childVersion  = mvDataVersion(child)
      val parentFiles   = spark.table(parent).inputFiles.toSet
      (1 to 2).foreach { _ =>
        refreshMv(parent)
        refreshMv(child)
        mvDataVersion(parent) shouldBe parentVersion
        mvDataVersion(child) shouldBe childVersion
        spark.table(parent).inputFiles.toSet shouldBe parentFiles
      }

      restartSpark(extraSparkConf)
      val afterClock = spark.sparkContext.startTime
      afterClock should be > beforeClock
      assertMvCorrect(parent, at(beforeClock))
      refreshMv(parent)
      mvDataVersion(parent) shouldBe parentVersion + 1L
      assertMvCorrect(parent, at(afterClock))
      checkFeed(parent, parentVersion + 1L, at(beforeClock), at(afterClock))
      val receipt  = sql(s"REFRESH MATERIALIZED VIEW $child EXPECT QUERY HASH '$hash' IF EXISTS").head()
      val evidence = new ObjectMapper().readTree(RefreshEvidence.evidence(spark, child, receipt.getString(4)))
      evidence.path("outcome").asText() shouldBe "incremental_executed"
      assertMvCorrect(child, grouped(at(afterClock)))
      checkFeed(child, mvDataVersion(child), grouped(at(beforeClock)), grouped(at(afterClock)))
      val currentChildVersion = mvDataVersion(child)
      refreshMv(parent)
      refreshMv(child)
      mvDataVersion(parent) shouldBe parentVersion + 1L
      mvDataVersion(child) shouldBe currentChildVersion
    }
  }

  it("emits only the net deletion for a shrinking duplicate bag at the application clock and emits just one delete") {
    val name  = "sfpc_shrink"
    val at    = java.time.Instant.ofEpochMilli(spark.sparkContext.startTime).toString
    val query = s"SELECT 7 AS k UNION ALL SELECT 7 AS k WHERE CURRENT_TIMESTAMP() = TIMESTAMP '$at'"
    sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS $query")
    val before   = mvDataVersion(name)
    val original = "SELECT 7 AS k UNION ALL SELECT 7 AS k"
    assertMvCorrect(name, original)
    restartSpark(extraSparkConf)
    refreshMv(name)
    assertMvCorrect(name, "SELECT 7 AS k")
    checkFeed(name, before + 1L, original, "SELECT 7 AS k")
  }

  Seq(("partition", "7 AS k, 1 AS p", "PARTITIONED BY (p)"), ("array", "array(7) AS k", "")).foreach {
    case (kind, columns, layout) =>
      it(s"refuses a source-free clock without exact changes for shrinking $kind duplicates") {
        val name = s"sfpc_duplicate_$kind"
        val at   = java.time.Instant.ofEpochMilli(spark.sparkContext.startTime).toString
        val one  = s"SELECT $columns"
        val two  = s"$one UNION ALL $one"
        intercept[IllegalArgumentException] {
          sql(
            s"CREATE MATERIALIZED VIEW $name $layout REFRESH POLICY INCREMENTAL STRICT AS $two WHERE CURRENT_TIMESTAMP() = TIMESTAMP '$at'"
          )
        }.getMessage should include("exact source-free clock changes")
        MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(name)) shouldBe None
      }
  }

  it("keeps a lone timestamp column pinned and publishes its exact change after a cold restart") {
    val name                     = "sfpc_clock_only"
    val query                    = "SELECT CURRENT_TIMESTAMP() AS ingestion_utc_time"
    def at(millis: Long): String = query.replace("CURRENT_TIMESTAMP()", s"timestamp_millis($millis)")
    val beforeClock              = spark.sparkContext.startTime
    sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    val before = mvDataVersion(name)
    assertMvCorrect(name, at(beforeClock))
    refreshMv(name)
    mvDataVersion(name) shouldBe before
    restartSpark(extraSparkConf)
    val afterClock = spark.sparkContext.startTime
    afterClock should be > beforeClock
    refreshMv(name)
    mvDataVersion(name) shouldBe before + 1L
    assertMvCorrect(name, at(afterClock))
    checkFeed(name, before + 1L, at(beforeClock), at(afterClock))
    refreshMv(name)
    mvDataVersion(name) shouldBe before + 1L
  }

  it("does not admit source-free clocks through the legacy intercept recompute path") {
    val mode = "spark.openivm.changeFeed.mode"
    val name = "sfpc_intercept_mv"
    restartSpark(extraSparkConf + (mode -> "intercept"))
    try {
      val failure = intercept[Exception] {
        sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS $literal").collect()
      }
      Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).mkString(" ") should
        include("NONDETERMINISTIC_EXPRESSION")
      spark.catalog.tableExists(name) shouldBe false
    } finally {
      restartSpark(extraSparkConf)
    }
  }

  it("still refuses other nondeterministic expressions in clocked source-free definitions") {
    Seq("rand()", "uuid()").zipWithIndex.foreach { case (expression, index) =>
      val name = s"sfpc_refused_$index"
      val failure = intercept[Exception] {
        sql(
          s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS " +
            s"SELECT CURRENT_TIMESTAMP() AS at_time, $expression AS value"
        ).collect()
      }
      Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).mkString(" ") should
        include("NONDETERMINISTIC_EXPRESSION")
      spark.catalog.tableExists(name) shouldBe false
    }
  }
}
