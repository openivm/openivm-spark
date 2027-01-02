package org.apache.spark.internal.config {
  object RuntimeConfigEntries {
    def remove(key: String): Unit = { ConfigEntry.knownConfigs.remove(key); () }
  }
}

package org.apache.spark.sql.internal.openivm {
  object RuntimeConfRegistration {
    def unregister(entry: org.apache.spark.internal.config.ConfigEntry[_]): Unit = {
      org.apache.spark.sql.internal.SQLConf.unregister(entry)
      org.apache.spark.internal.config.RuntimeConfigEntries.remove(entry.key)
    }
  }
}

package org.openivm.spark.commands {

  import org.apache.spark.sql.internal.SQLConf
  import org.apache.spark.sql.internal.openivm.RuntimeConfRegistration
  import org.openivm.spark.common.{FeatureGate, MvCatalog, SparkRelease}
  import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

  class RuntimeSettingsFingerprintSpec extends IvmParitySpecBase("runtime-settings-fingerprint") with CdfMode {
    override protected def extraSparkConf: Map[String, String] =
      Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")
    private val hash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    it("keeps named lazy semantic defaults stable until their effective value changes") {
      val before = FullSourceSnapshot.settings(spark)
      if (spark.version.startsWith("4.1.")) {
        val disabled = Map("spark.sql.collation.trim.enabled" -> "false")
        spark.sessionState.conf.getAllDefinedConfs.exists(_._1 == disabled.head._1) shouldBe false
        MvCommandHelper.withSessionConf(spark, disabled)(FullSourceSnapshot.settings(spark) should not be before)
        Seq(
          "ALLOW_COLLATIONS_IN_MAP_KEYS",
          "OBJECT_LEVEL_COLLATIONS_ENABLED",
          "SCHEMA_LEVEL_COLLATIONS_ENABLED",
          "TRIM_COLLATION_ENABLED",
          "COLLATION_AWARE_HASHING_ENABLED"
        ).foreach(name => SQLConf.getClass.getMethod(name).invoke(SQLConf))
        FullSourceSnapshot.settings(spark) shouldBe before
        MvCommandHelper.withSessionConf(spark, disabled)(FullSourceSnapshot.settings(spark) should not be before)
      }
    }

    it("counts an explicit setting only as far as this Spark version reads it") {
      val before = FullSourceSnapshot.settings(spark)
      def under(key: String, value: String): String =
        MvCommandHelper.withSessionConf(spark, Map(key -> value))(FullSourceSnapshot.settings(spark))
      under("spark.sql.ansi.strictIndexOperator", "true") shouldBe before
      val rebase      = "spark.sql.parquet.datetimeRebaseModeInRead"
      val alternative = "spark.sql.legacy.parquet.datetimeRebaseModeInRead"
      under(alternative, spark.conf.get(rebase)) shouldBe before
      val renamed = under(alternative, "LEGACY")
      renamed should not be before
      renamed shouldBe under(rebase, "LEGACY")
      val changing = Seq(
        "files.supportSecondOffsetFormat"                                   -> false,
        "optimizer.decorrelateInnerQuery.enabled"                           -> false,
        "optimizer.decorrelateSubqueryLegacyIncorrectCountHandling.enabled" -> true,
        "optimizer.enableJsonExpressionOptimization"                        -> false,
        "optimizer.metadataOnly"                                            -> true,
        "optimizer.nestedSchemaPruning.enabled"                             -> false
      ) ++ (if (!spark.version.startsWith("4.")) Nil
            else
              Seq(
                "optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled" -> true,
                "optimizer.decorrelateSubqueryPreventConstantHoldingForCountBug.enabled"  -> false,
                "optimizer.decorrelateUnionOrSetOpUnderLimit.enabled"                     -> false
              ))
      val excluded = "spark.sql.optimizer.excludedRules"
      under(excluded, "") shouldBe before
      under(excluded, "org.apache.spark.sql.catalyst.optimizer.OptimizeCsvJsonExprs") should not be before
      changing.foreach { case (key, changed) =>
        withClue(s"$key: ") {
          under(s"spark.sql.$key", (!changed).toString) shouldBe before
          under(s"spark.sql.$key", changed.toString) should not be before
        }
      }
    }

    it("recomputes a FULL view after a correlated COUNT changes its result") {
      val flag = "spark.sql.optimizer.decorrelateSubqueryLegacyIncorrectCountHandling.enabled"
      sql("CREATE TABLE rsf_outer USING DELTA AS SELECT * FROM VALUES (1),(2) AS t(k)")
      sql("CREATE TABLE rsf_inner USING DELTA AS SELECT 1 AS k")
      val query =
        "SELECT t.k,(SELECT count(*) FROM rsf_inner s WHERE s.k=t.k GROUP BY s.k) AS n FROM rsf_outer t"
      MvCommandHelper.withSessionConf(spark, Map(flag -> "true"))(
        sql(s"CREATE MATERIALIZED VIEW rsf_count REFRESH POLICY FULL AS $query")
      )
      assertMvCorrect("rsf_count", "SELECT * FROM VALUES (1,1L),(2,0L) AS t(k,n)")
      refreshMv("rsf_count")
      assertMvCorrect("rsf_count", "SELECT * FROM VALUES (1,1L),(2,CAST(NULL AS BIGINT)) AS t(k,n)")
    }

    it("recomputes a FULL view that ran without nested pruning or the JSON simplification") {
      sql("CREATE TABLE rsf_nested USING DELTA AS SELECT 1 AS id, named_struct('a', 1) AS s")
      sql("ALTER TABLE rsf_nested ADD COLUMNS (s.b INT)")
      sql("CREATE TABLE rsf_json USING DELTA AS SELECT 1 AS id, timestamp_micros(1704067200123456) AS ts")
      Seq(
        ("nestedSchemaPruning.enabled", "rsf_nested_mv", "SELECT id, s.b AS b FROM rsf_nested WHERE s IS NOT NULL"),
        (
          "enableJsonExpressionOptimization",
          "rsf_json_mv",
          "SELECT id, from_json(to_json(named_struct('ts', ts)), 'ts TIMESTAMP').ts AS ts FROM rsf_json"
        )
      ).foreach { case (flag, view, query) =>
        MvCommandHelper.withSessionConf(spark, Map(s"spark.sql.optimizer.$flag" -> "false"))(
          sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY FULL AS $query")
        )
        refreshMv(view)
        withClue(s"$flag: ")(assertMvCorrect(view, query))
      }
    }

    it("ignores new and changed unset defaults and physical settings without changing incremental rows") {
      sql("CREATE TABLE rsf_input (k INT, v BIGINT, day DATE) USING DELTA")
      sql("INSERT INTO rsf_input VALUES (1,10,current_date()),(1,20,current_date())")
      val queries = Map(
        "rsf_projection" -> "SELECT k, v FROM rsf_input",
        "rsf_window"     -> "SELECT k,v,row_number() OVER (PARTITION BY k ORDER BY v) AS rn FROM rsf_input",
        "rsf_clock"      -> "SELECT k,v FROM rsf_input WHERE day >= date_sub(current_date(),2)"
      )
      val defaultKey = "spark.sql.openivm.test.unsetRuntimeDefault"
      var entry      = SQLConf.buildConf(defaultKey).stringConf.createWithDefault("first")
      try {
        queries.foreach { case (view, query) =>
          sql(
            s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
              s"REFRESH POLICY INCREMENTAL STRICT AS $query"
          )
        }
        val before = FullSourceSnapshot.settings(spark)
        RuntimeConfRegistration.unregister(entry)
        entry = SQLConf.buildConf(defaultKey).stringConf.createWithDefault("second")
        val added = SQLConf.buildConf("spark.sql.parquet.native.writer.newDefault").booleanConf.createWithDefault(true)
        try
          MvCommandHelper.withSessionConf(
            spark,
            Map(
              "spark.sql.shuffle.partitions"                        -> "3",
              "spark.sql.parquet.vorder.enabled"                    -> "true",
              "spark.sql.legacy.createHiveTableByDefault"           -> "true",
              "spark.sql.legacy.replaceDatabricksSparkAvro.enabled" -> "false",
              "spark.sql.parquet.native.writer.enabled"             -> "true",
              "spark.sql.join.preferSortMergeJoin"                  -> "false",
              "spark.sql.parquet.datetimeRebaseModeInWrite"         -> "CORRECTED",
              "spark.sql.parquet.int96RebaseModeInWrite"            -> "CORRECTED"
            )
          ) {
            FullSourceSnapshot.settings(spark) shouldBe before
            sql("INSERT INTO rsf_input VALUES (2,30,current_date())")
            queries.foreach { case (view, query) =>
              sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS")
                .head()
                .getAs[String]("outcome") shouldBe "incremental_executed"
              assertMvCorrect(view, query)
            }
          }
        finally RuntimeConfRegistration.unregister(added)
      } finally RuntimeConfRegistration.unregister(entry)
    }

    it("keeps defaulted semantic settings and refuses ANSI and time-zone drift") {
      val session = spark.newSession()
      val ansi    = "spark.sql.ansi.enabled"
      session.conf.unset(ansi)
      val defaulted = FullSourceSnapshot.settings(session)
      MvCommandHelper.withSessionConf(session, Map(ansi -> session.conf.get(ansi))) {
        FullSourceSnapshot.settings(session) shouldBe defaulted
      }
      MvCommandHelper.withSessionConf(session, Map(ansi -> (!session.conf.get(ansi).toBoolean).toString)) {
        FullSourceSnapshot.settings(session) should not be defaulted
      }
      sql("CREATE TABLE rsf_semantic_src (k INT, ts TIMESTAMP) USING DELTA")
      sql("INSERT INTO rsf_semantic_src VALUES (1, timestamp'2025-01-01 00:00:00')")
      val query = "SELECT k, CAST(ts AS STRING) AS rendered FROM rsf_semantic_src"
      sql(s"CREATE MATERIALIZED VIEW rsf_semantic REFRESH POLICY INCREMENTAL STRICT AS $query")
      val id       = spark.sessionState.sqlParser.parseTableIdentifier("rsf_semantic")
      val meta     = MvCatalog.lookup(spark, id).get
      val plan     = spark.sql(query).queryExecution.analyzed
      val baseline = meta.properties(WindowPartitionKeys.IncrementalSettingsKey)
      val initial  = FullSourceSnapshot.settings(spark)
      sql("INSERT INTO rsf_semantic_src VALUES (2, timestamp'2025-01-02 00:00:00')")
      Seq(
        "spark.sql.ansi.enabled"     -> (!spark.sessionState.conf.ansiEnabled).toString,
        "spark.sql.session.timeZone" -> "Pacific/Honolulu"
      ).foreach { case (key, value) =>
        MvCommandHelper.withSessionConf(spark, Map(key -> value)) {
          FullSourceSnapshot.settings(spark) should not be initial
          WindowPartitionKeys.matchesSettings(spark, baseline, plan) shouldBe false
          intercept[Exception](sql("REFRESH MATERIALIZED VIEW rsf_semantic").collect())
          MvCatalog.lookup(spark, id).get shouldBe meta
        }
      }
      val semanticKey = "spark.sql.legacy.openivm.test.runtimeDefault"
      var entry       = SQLConf.buildConf(semanticKey).booleanConf.createWithDefault(false)
      try {
        val before = FullSourceSnapshot.settings(spark)
        RuntimeConfRegistration.unregister(entry)
        entry = SQLConf.buildConf(semanticKey).booleanConf.createWithDefault(true)
        FullSourceSnapshot.settings(spark) shouldBe before
        MvCommandHelper.withSessionConf(spark, Map("spark.sql.openivm.test.unknownSemanticOption" -> "false")) {
          FullSourceSnapshot.settings(spark) shouldBe before
        }
      } finally RuntimeConfRegistration.unregister(entry)
    }

    it("keeps microsecond timestamp encodings incremental and refuses a millisecond writer") {
      val key = "spark.sql.parquet.outputTimestampType"
      MvCommandHelper.withSessionConf(spark, Map(key -> "TIMESTAMP_MICROS")) {
        sql("CREATE TABLE rsf_precision_src (k INT, ts TIMESTAMP) USING DELTA")
        sql("INSERT INTO rsf_precision_src VALUES (1, timestamp_micros(1704067200123456))")
        val query = "SELECT k, ts FROM rsf_precision_src"
        sql(s"CREATE MATERIALIZED VIEW rsf_precision REFRESH POLICY INCREMENTAL STRICT AS $query")
        sql("INSERT INTO rsf_precision_src VALUES (2, timestamp_micros(1704067200654321))")
        MvCommandHelper.withSessionConf(spark, Map(key -> "INT96")) {
          refreshMv("rsf_precision")
          assertMvCorrect("rsf_precision", query)
        }
        val id     = spark.sessionState.sqlParser.parseTableIdentifier("rsf_precision")
        val before = MvCatalog.lookup(spark, id).get
        sql("INSERT INTO rsf_precision_src VALUES (3, timestamp_micros(1704067200111222))")
        MvCommandHelper.withSessionConf(spark, Map(key -> "TIMESTAMP_MILLIS")) {
          intercept[Exception](sql("REFRESH MATERIALIZED VIEW rsf_precision").collect())
          MvCatalog.lookup(spark, id).get shouldBe before
          assertMvCorrect("rsf_precision", query + " WHERE k < 3")
        }
      }
    }

    it("counts the exact Spark version only for a query that reads it") {
      def plan(value: String) = spark.sql(s"SELECT $value AS v").queryExecution.analyzed
      val settings            = FullSourceSnapshot.settings(spark)
      FullSourceSnapshot.settings(spark, plans = Seq(plan("upper('a')"))) shouldBe settings
      FullSourceSnapshot.settings(spark, plans = Seq(plan("upper(version())"))) should not be settings
      def values(value: String) = Seq(spark.sql(s"SELECT v FROM VALUES ($value) AS t(v)").queryExecution.analyzed)
      FullSourceSnapshot.settings(spark, plans = values("'a'")) shouldBe settings
      FullSourceSnapshot.settings(spark, plans = values("array(version())")) should not be settings
      def window(value: String) =
        WindowPartitionKeys
          .baselineSettings(spark, org.openivm.spark.common.RefreshTypeCode.WindowPartition, false, plan(value), false)
          .get
          ._2
      window("upper(version())") should not be window("upper('a')")
      WindowPartitionKeys.matchesSettings(spark, window("upper(version())"), plan("upper(version())")) shouldBe true
    }

    it("normalizes patch and vendor builds without accepting another Spark line or prerelease") {
      SparkRelease("4.1.1.5.5.123.1") shouldBe SparkRelease("4.1.1.5.5.456.2")
      SparkRelease("4.1.1.5.5-20270115") shouldBe "4.1"
      SparkRelease("3.3.1.5.2-100223822") shouldBe "3.3"
      SparkRelease("3.5.1.7") shouldBe "3.5"
      SparkRelease("4.1.2.7") shouldBe SparkRelease("4.1.1.7")
      SparkRelease("3.5.5.7") should not be SparkRelease("4.1.2.7")
      SparkRelease("4.1.0-SNAPSHOT") shouldBe "4.1.0-SNAPSHOT"
      SparkRelease("4.1.0-preview1") shouldBe "4.1.0-preview1"
      SparkRelease("4.1.1-rc1") shouldBe "4.1.1-rc1"
      SparkRelease("4.1.1.7-custom") shouldBe "4.1.1.7-custom"
    }
  }
}
