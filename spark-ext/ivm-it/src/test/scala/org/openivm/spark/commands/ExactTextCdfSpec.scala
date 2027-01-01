package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  FeatureGate,
  MvCatalog,
  PublicOutputNames,
  RetainedDeltaRows,
  SourceVersionChangeBatch,
  SourceVersionDelta,
  StagingDeltaView
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ExactTextCdfSpec extends IvmParitySpecBase("exact-text-cdf") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey        -> "false",
    AppendOnlyProjection.EnabledKey             -> "true",
    FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true"
  )

  private val strict = "REFRESH POLICY INCREMENTAL STRICT"
  private val local  = "WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"

  // INCREMENTAL STRICT refuses rows its historical cut cannot prove: a view with a typed error, a Delta subscription
  // with its unproven target (#363).
  private def refused(subscription: Boolean)(refresh: => Unit): Throwable =
    if (subscription) intercept[DeltaInputRefresh.UnprovenTarget](refresh) else intercept[AnalysisException](refresh)

  it("preserves distinct malformed STRING keys across joined incremental refreshes") {
    val hash = "0123456789abcdef0123456789abcdef"
    val l    = "etc_rank_l"
    val r    = "etc_rank_r"
    sql(s"CREATE TABLE $l (k STRING, n INT, id INT) USING DELTA")
    sql(s"CREATE TABLE $r (id INT, label STRING) USING DELTA")
    sql(s"INSERT INTO $l VALUES ('a',1,1),(CAST(X'EFBFBD' AS STRING),4,2)")
    sql(s"INSERT INTO $r VALUES (1,'ok'),(2,'replacement')")
    val ranked = s"SELECT k,n,id,ROW_NUMBER() OVER (PARTITION BY k ORDER BY n DESC,struct(*)) rn FROM $l"
    val select = "SELECT b.k,b.n,d.label FROM"
    val join   = s"b LEFT JOIN $r d ON b.id=d.id"
    val cases = Seq(
      "etc_rank_outside_mv" -> s"$select ($ranked) $join WHERE b.rn=1",
      "etc_rank_inside_mv"  -> s"$select (SELECT * FROM ($ranked) WHERE rn=1) $join"
    )
    val properties = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')"
    cases.foreach { case (mv, query) => sql(s"CREATE MATERIALIZED VIEW $mv $properties $strict AS $query") }
    sql(s"INSERT INTO $l VALUES ('b',2,1),(CAST(X'81' AS STRING),3,1)")
    cases.foreach { case (mv, query) =>
      val refresh = s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS"
      sql(refresh).head().getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect(mv, query)
      sql(refresh).head().getAs[String]("outcome") shouldBe "no_pending_deltas"
    }
  }

  it("registers exact STRING keys for a bounded version advance") {
    val src = "etc_advance_src"
    sql(s"CREATE TABLE $src (k STRING) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql(s"INSERT INTO $src VALUES (CAST(X'EFBFBD' AS STRING))")
    sql(s"INSERT INTO $src VALUES (CAST(X'81' AS STRING))")
    val name = StagingDeltaView.deltaViewName(src)
    SourceVersionDelta.registerSourceDeltaView(spark, SourceVersionChangeBatch(src, 1L, 2L), spark.table(src).schema)
    try {
      val actual   = spark.table(name).select("k", "openivm_multiplicity")
      val expected = sql("SELECT CAST(X'81' AS STRING) k,1 openivm_multiplicity")
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    } finally spark.catalog.dropTempView(name)
  }

  it("leaves a later STRING append for the next collected CDF interval") {
    val src = "etc_bound_src"
    val mv  = "etc_bound_mv"
    sql(s"CREATE TABLE $src (k STRING) USING DELTA")
    sql(s"CREATE MATERIALIZED VIEW $mv $strict AS SELECT k AS label FROM $src")
    sql(s"INSERT INTO $src VALUES (CAST(X'80' AS STRING))")
    CommandConcurrencyInjection.withAfterRefreshCollect {
      sql(s"INSERT INTO $src VALUES (CAST(X'EFBFBD' AS STRING))").collect()
    }(refreshMv(mv))
    assertMvCorrect(mv, "SELECT CAST(X'80' AS STRING) AS label")
    refreshMv(mv)
    assertMvCorrect(mv, s"SELECT k AS label FROM $src")
  }

  it("keeps exact DISTINCT text keys through duplicate and last-copy retractions") {
    val src   = "etc_distinct_src"
    val mv    = "etc_distinct_mv"
    val query = s"SELECT DISTINCT k FROM $src"
    sql(s"CREATE TABLE $src (k STRING, id INT) USING DELTA")
    sql(s"INSERT INTO $src SELECT CAST(X'80FF' AS STRING), CAST(id AS INT) FROM range(3)")
    sql(s"INSERT INTO $src VALUES (CAST(X'EFBFBDEFBFBD' AS STRING),3),(NULL,4),(NULL,5),('ok',6)")
    sql(s"CREATE MATERIALIZED VIEW $mv AS $query")
    def check(dml: String): Unit = {
      sql(dml)
      refreshMv(mv)
      assertMvCorrect(mv, query)
      val stored =
        spark.read.format("delta").load(mvDataLocation(mv)).selectExpr("hex(k)", DistinctPresence.CountColumn)
      val expected = sql(s"SELECT hex(k),count(*) FROM $src GROUP BY k")
      stored.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(stored).count() shouldBe 0L
    }
    check(s"DELETE FROM $src WHERE id IN (0,4)")
    check(s"UPDATE $src SET k=CAST(X'EFBFBDEFBFBD' AS STRING) WHERE id=1")
    check(s"INSERT INTO $src VALUES (CAST(X'80FF' AS STRING),7),(CAST(X'C3' AS STRING),8)")
    check(s"DELETE FROM $src WHERE id IN (2,5,7)")
  }

  it("rejects a historical DISTINCT count collision even when visible membership matches") {
    val src   = "etc_prior_distinct_src"
    val mv    = "etc_prior_distinct_mv"
    val query = s"SELECT DISTINCT k AS ${DistinctPresence.CountColumn} FROM $src"
    sql(s"CREATE TABLE $src (k STRING, id INT) USING DELTA")
    sql(s"CREATE MATERIALIZED VIEW $mv $strict AS $query")
    sql(
      s"INSERT INTO $src VALUES (CAST(X'80' AS STRING),1),(CAST(X'EFBFBD' AS STRING),2),(CAST(X'EFBFBD' AS STRING),3)"
    )
    refreshMv(mv)
    val id   = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    def meta = MvCatalog.lookup(spark, id).get
    val key  = PublicOutputNames.of(meta.properties).physical(DistinctPresence.CountColumn)
    def historical(invalidCount: Int): Unit = {
      CommandLocalState.withDmlBypass {
        sql(
          s"UPDATE delta.`${meta.location}` SET ${DistinctPresence.CountColumn}=" +
            s"IF(hex($key)='80',$invalidCount,3-$invalidCount) WHERE hex($key) IN ('80','EFBFBD')"
        ).collect()
      }
      MvCatalog.upsert(spark, meta.copy(lastVersion = mvDataVersion(mv)))
    }
    historical(1)
    sql(s"INSERT INTO $src VALUES ('ok',4)")
    refreshMv(mv)
    historical(2)
    assertMvCorrect(mv, query)
    val before = meta
    sql(s"DELETE FROM $src WHERE id=1")
    refused(subscription = false)(refreshMv(mv)).getMessage should include("historical CDF text cut")
    meta shouldBe before
    mvDataVersion(mv) shouldBe before.lastVersion
  }

  for ((mode, options) <- Seq("ordinary" -> "", "subscription" -> local)) {
    it(s"preserves duplicate and grouped STRING bytes across $mode CDF retractions") {
      val src    = s"etc_src_$mode"
      val rows   = s"etc_rows_$mode"
      val groups = s"etc_groups_$mode"
      sql(s"CREATE TABLE $src (k STRING, id INT) USING DELTA")
      sql(s"INSERT INTO $src SELECT CAST(X'80FF' AS STRING), CAST(id AS INT) FROM range(3)")
      sql(s"INSERT INTO $src VALUES (CAST(X'EFBFBDEFBFBD' AS STRING),11),('ok',10),(NULL,12)")
      val policy = if (options.isEmpty) "" else strict
      sql(s"CREATE MATERIALIZED VIEW $rows $policy AS SELECT k FROM $src $options")
      sql(s"CREATE MATERIALIZED VIEW $groups $strict AS SELECT k,count(*) n FROM $src $options GROUP BY k")
      def check(): Unit = {
        refreshMv(rows)
        assertMvCorrect(rows, s"SELECT k FROM $src")
        refreshMv(groups)
        assertMvCorrect(groups, s"SELECT k,count(*) n FROM $src GROUP BY k")
      }
      sql(s"DELETE FROM $src WHERE id=0")
      check()
      sql(s"UPDATE $src SET k=CAST(X'80' AS STRING) WHERE id=10")
      check()
      sql(s"DELETE FROM $src WHERE id=11")
      check()
      // Same JVM spelling, different byte sequence. A decoded net-zero check loses this change.
      sql(s"UPDATE $src SET k=CAST(X'EFBFBD' AS STRING) WHERE id=10")
      check()
      sql(s"INSERT INTO $src VALUES (CAST(X'F09F9880275C' AS STRING),13),(CAST(X'80' AS STRING),14)")
      check()
      sql(s"DELETE FROM $src WHERE id>=12")
      check()
    }

    it(s"accepts a compatible historical $mode group and rejects a previously misapplied count") {
      val src = s"etc_prior_src_$mode"
      val mv  = s"etc_prior_mv_$mode"
      sql(s"CREATE TABLE $src (k STRING, id INT) USING DELTA")
      sql(s"CREATE MATERIALIZED VIEW $mv $strict AS SELECT k,count(*) n FROM $src $options GROUP BY k")
      sql(s"INSERT INTO $src VALUES (CAST(X'80' AS STRING),1),(CAST(X'EFBFBD' AS STRING),2)")
      refreshMv(mv)
      val id   = spark.sessionState.sqlParser.parseTableIdentifier(mv)
      def meta = MvCatalog.lookup(spark, id).get
      def historical(count: Int): Unit = {
        CommandLocalState.withDmlBypass {
          sql(s"UPDATE delta.`${meta.location}` SET n=$count WHERE hex(k)='EFBFBD'").collect()
        }
        MvCatalog.upsert(spark, meta.copy(lastVersion = mvDataVersion(mv)))
      }
      historical(1)
      sql(s"INSERT INTO $src VALUES ('ok',3)")
      refreshMv(mv)
      assertMvCorrect(mv, s"SELECT k,count(*) n FROM $src GROUP BY k")
      historical(-1)
      val before = meta
      sql(s"DELETE FROM $src WHERE id=2")
      refused(options.nonEmpty)(refreshMv(mv)).getMessage should include("historical CDF text cut")
      meta shouldBe before
      mvDataVersion(mv) shouldBe before.lastVersion
    }

    it(s"refuses an incompatible advanced $mode text cut before writing or consuming a change") {
      val src = s"etc_old_src_$mode"
      val mv  = s"etc_old_mv_$mode"
      sql(s"CREATE TABLE $src (k STRING, id INT) USING DELTA")
      sql(s"CREATE MATERIALIZED VIEW $mv $strict AS SELECT k,id FROM $src $options")
      sql(s"INSERT INTO $src VALUES (CAST(X'80' AS STRING),7)")
      refreshMv(mv)
      val id   = spark.sessionState.sqlParser.parseTableIdentifier(mv)
      def meta = MvCatalog.lookup(spark, id).get
      val name = MvCommandHelper.metaName(meta.name)
      // Persist the row a pre-upgrade DeltaCDFRelation append wrote, with its real source cursor.
      CommandLocalState.withDmlBypass {
        sql(s"UPDATE delta.`${meta.location}` SET k=CAST(X'EFBFBD' AS STRING) WHERE id=7").collect()
      }
      MvCatalog.upsert(spark, meta.copy(lastVersion = mvDataVersion(mv)))
      def progress = (
        mvDataVersion(mv),
        meta.lastVersion,
        meta.properties,
        CdfWatermarkCatalog.getAll(spark, name, meta.sourceTables),
        RetainedDeltaRows.pending(spark, name)
      )
      val before = progress
      sql(s"DELETE FROM $src WHERE id=7")
      refused(options.nonEmpty)(refreshMv(mv)).getMessage should include("historical CDF text cut")
      progress shouldBe before
      assertMvCorrect(mv, "SELECT CAST(X'EFBFBD' AS STRING) k,7 id")
    }
  }
}
