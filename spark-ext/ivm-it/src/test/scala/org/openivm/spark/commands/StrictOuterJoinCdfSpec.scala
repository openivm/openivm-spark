package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  RefreshProfileCatalog,
  RefreshTypeCode
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StrictOuterJoinCdfSpec extends IvmParitySpecBase("strict-outer-join") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false", FeatureGate.ProfileRefreshKey -> "true")

  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  private def guarded(view: String) =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def metadata(view: String) =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  private def sameBag(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def changes(path: String, version: Long) = spark.read
    .format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion", version)
    .option("endingVersion", version)
    .load(path)

  private def assertReplacement(view: String, before: Long, scope: String): Unit = {
    val path  = mvDataLocation(view)
    val after = mvDataVersion(view)
    after shouldBe before + 1
    sql(s"DESCRIBE HISTORY delta.`$path`").head().getAs[String]("operation") shouldBe "MERGE"
    def images(v: Long, kind: String) =
      sql(s"SELECT *, '$kind' AS _change_type FROM delta.`$path` VERSION AS OF $v WHERE $scope")
    val expected = images(before, "delete").union(images(after, "insert"))
    sameBag(changes(path, after).selectExpr(expected.columns.toSeq: _*), expected)
  }

  Seq("rocksdb", "delta").foreach { backend =>
    it(s"publishes the changed-left bag in one commit at the collected $backend cut") {
      MvCommandHelper.withSessionConf(spark, Map(FeatureGate.CatalogBackendKey -> backend)) {
        val orders = s"sjo_orders_$backend"
        val labels = s"sjo_lookup_$backend"
        val view   = s"sjo_cut_$backend"
        val child  = s"sjo_counts_$backend"
        val query  = s"SELECT o.d, l.label FROM $orders o LEFT JOIN $labels l ON o.k = l.k"
        def at(v: Long) =
          s"SELECT o.d, l.label FROM $orders VERSION AS OF $v o LEFT JOIN $labels VERSION AS OF 1 l ON o.k = l.k"
        def counts(source: String) = s"SELECT d, label, COUNT(*) AS n FROM $source GROUP BY d, label"
        sql(s"CREATE TABLE $orders (slot INT, k STRING, d DATE) USING DELTA PARTITIONED BY (d)")
        sql(s"""INSERT INTO $orders VALUES (1,'a',DATE'2025-01-01'), (2,'a',DATE'2025-01-01'),
               |(3,NULL,DATE'2025-01-01'), (4,'a',DATE'2025-01-02')""".stripMargin)
        sql(s"CREATE TABLE $labels (slot INT, k STRING, label STRING) USING DELTA")
        sql(s"INSERT INTO $labels VALUES (3,'b','L'), (4,NULL,'R')")
        sql(s"CREATE MATERIALIZED VIEW $view $strict AS $query")
        sql(s"CREATE MATERIALIZED VIEW $child $strict AS ${counts(view)}")
        val start = mvDataVersion(view)
        def check(cut: Long, published: Long, outcome: String): Unit = {
          val meta = metadata(view)
          meta.refreshType shouldBe RefreshTypeCode.SimpleProjection
          meta.lastVersion shouldBe published
          mvDataVersion(view) shouldBe published
          meta.changeWatermarks shouldBe Map(
            s"default.$orders" -> ChangeWatermark.DeltaVersion(cut),
            s"default.$labels" -> ChangeWatermark.DeltaVersion(1)
          )
          CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables) shouldBe Map(s"default.$orders" -> cut)
          assertMvCorrect(view, at(cut))
          guarded(child).getAs[String]("outcome") shouldBe outcome
          metadata(child).changeWatermarks shouldBe Map(s"default.$view" -> ChangeWatermark.DeltaVersion(published))
          assertMvCorrect(child, counts(s"(${at(cut)}) q"))
        }

        val writer = spark.newSession()
        sql(s"UPDATE $orders SET k='b' WHERE slot=1")
        CommandConcurrencyInjection
          .withAfterRefreshCollect {
            writer.sql(s"INSERT INTO $orders VALUES (5,'a',DATE'2025-01-01')").collect()
          }(guarded(view))
          .getAs[String]("outcome") shouldBe "incremental_executed"
        DeltaTableVersion.requireLatest(spark, orders) shouldBe 3L
        assertReplacement(view, start, "openivm_left_key IN ('a','b')")
        check(2, start + 1, "incremental_executed")

        guarded(view).getAs[String]("outcome") shouldBe "incremental_executed"
        check(3, start + 2, "incremental_executed")
        val path = mvDataLocation(view)
        sql(s"DESCRIBE HISTORY delta.`$path`").head().getAs[String]("operation") shouldBe "WRITE"
        sameBag(
          changes(path, start + 2).select("d", "label", "_change_type"),
          sql(s"SELECT *, 'insert' FROM (${at(3)} WHERE o.slot=5) late")
        )

        val consumed = mvDataVersion(child)
        guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
        check(3, start + 2, "no_pending_deltas")
        mvDataVersion(child) shouldBe consumed
      }
    }
  }

  it("replaces repeated matches and NULL keys without rewriting a cancelled group") {
    val view = "sjo_moved"
    sql("CREATE TABLE sjo_moves (id INT, k INT, rev INT) USING DELTA")
    sql("CREATE TABLE sjo_names (k INT, label STRING) USING DELTA")
    sql("INSERT INTO sjo_moves VALUES (1,10,0),(2,10,0),(3,20,0),(4,30,0)")
    sql("INSERT INTO sjo_names VALUES (10,'old'),(20,'dup'),(20,'dup'),(NULL,'ignored'),(30,'stable')")
    val query = "SELECT o.id, l.label FROM sjo_moves o LEFT JOIN sjo_names l ON o.k=l.k"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    def state = {
      val meta = metadata(view)
      (mvDataVersion(view), meta.changeWatermarks, CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables))
    }
    val before = state
    sql("UPDATE sjo_moves SET k=CASE id WHEN 1 THEN 20 WHEN 2 THEN NULL ELSE k END, rev=rev+1")
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.files.ignoreMissingFiles" -> "true")) {
      val failure = intercept[RuntimeException](refreshMv(view))
      failure.getCause shouldBe a[IllegalStateException]
      failure.getCause.getMessage should include("complete signed left_join input cut")
    }
    state shouldBe before

    def publish(): Unit = {
      val start = mvDataVersion(view)
      refreshMv(view)
      assertReplacement(view, start, "id <> 4")
      assertMvCorrect(view, query)
    }
    publish()
    sql("UPDATE sjo_moves SET k=20 WHERE id=2")
    publish()
  }

  it("retracts and restores null-extended copies on a qualified composite lookup without rewriting siblings") {
    val view = "sjo_enriched"
    sql("CREATE TABLE sjo_facts (k STRING, t TIMESTAMP) USING DELTA")
    sql("INSERT INTO sjo_facts VALUES ('x','2024-01-01'),('x','2024-01-01'),('x','2024-01-02'),(NULL,'2024-01-01')")
    Seq("sjo_tags", "sjo_codes", "sjo_labels").foreach { table =>
      sql(s"CREATE TABLE $table (k STRING, t TIMESTAMP, v STRING) USING DELTA")
      sql(s"INSERT INTO $table VALUES ('x','2024-01-02','same'),(NULL,'2024-01-01','none')")
    }
    sql("INSERT INTO sjo_tags VALUES ('x','2024-01-01','a')")
    sql("INSERT INTO sjo_codes VALUES ('x','2024-01-01','b')")
    val body = """SELECT f.k, f.t, a.v AS tag, b.v AS code, c.v AS label
                 |FROM sjo_facts f
                 |LEFT JOIN sjo_tags a ON f.k=a.k AND f.t=a.t
                 |LEFT JOIN sjo_codes b ON f.k=b.k AND f.t=b.t
                 |LEFT JOIN `spark_catalog`.`default`.sjo_labels c ON f.k=c.k AND f.t=c.t""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    meta.refreshType shouldBe RefreshTypeCode.SimpleProjection
    assertMvCorrect(view, body)

    def changesAfter(version: Long) = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation(view))

    def check(withdrawn: Int, selected: Int): Unit = {
      val before = mvDataVersion(view)
      val row    = guarded(view)
      row.getAs[String]("outcome") shouldBe "incremental_executed"
      row.getAs[String]("reason") shouldBe "left_join_affected_keys"
      assertMvCorrect(view, body)
      val scope = RefreshProfileCatalog
        .scanAll(spark)
        .find(s => s.refreshId == row.getAs[String]("refresh_id") && s.stepName == "left_join_execution_scope")
        .get
      scope.detail should endWith(s";selected_rows=$selected")
      mvDataVersion(view) shouldBe before + 1
      val changes = changesAfter(before)
      changes.where("k IS NULL OR t <> TIMESTAMP '2024-01-01'").count() shouldBe 0L
      changes.where("_change_type='delete'").count() shouldBe withdrawn.toLong
      changes.where("_change_type='insert'").count() shouldBe selected.toLong
    }

    sql("INSERT INTO sjo_labels VALUES ('x','2024-01-01','late')")
    check(2, 2)
    sql("INSERT INTO sjo_labels VALUES ('x','2024-01-01','late'),(NULL,'2024-01-01','ignored')")
    check(2, 4)
    sql("DELETE FROM sjo_labels WHERE v='late'")
    check(4, 2)

    // A match with a NULL payload leaves the result bag unchanged but consumes the cut.
    val version = mvDataVersion(view)
    sql("INSERT INTO sjo_labels VALUES ('x','2024-01-01',NULL)")
    guarded(view).getAs[String]("outcome") shouldBe "incremental_executed"
    guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
    mvDataVersion(view) shouldBe version
    assertMvCorrect(view, body)

    sql("UPDATE sjo_facts SET k='y' WHERE k='x' AND t=TIMESTAMP '2024-01-01'")
    sql("UPDATE sjo_labels SET k='y',v='moved' WHERE v IS NULL")
    check(2, 2)

    val prior = mvDataVersion(view)
    sql("INSERT INTO sjo_facts VALUES ('x','2024-01-02')")
    guarded(view).getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(view, body)
    changesAfter(prior).select("_change_type").collect().toSeq.map(_.getString(0)) shouldBe Seq("insert")
  }

  it("refuses an ahead lookup cursor and a feed gap even when strict overwrite repair is enabled") {
    val view = "sjo_guard"
    sql("CREATE TABLE sjo_left (id INT) USING DELTA")
    sql("CREATE TABLE sjo_right (id INT, v STRING) USING DELTA")
    sql("INSERT INTO sjo_left VALUES (1),(2)")
    val body = "SELECT f.id, r.v FROM sjo_left f LEFT JOIN `default`.`sjo_right` r ON f.id=r.id"
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    def meta  = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    def state = (mvDataVersion(view), meta.changeWatermarks, CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables))
    val source = meta.sourceTables.find(_.endsWith(".sjo_right")).get
    spark.conf.set(FeatureGate.StrictRepairEnabledKey, "true")
    try {
      sql("INSERT INTO sjo_right VALUES (1,'first')")
      CdfWatermarkCatalog.put(spark, view, source, DeltaTableVersion.requireLatest(spark, source))
      val ahead = state
      intercept[IllegalStateException](guarded(view)).getMessage should include("watermark")
      state shouldBe ahead
      CdfWatermarkCatalog.removeSources(spark, view, Seq(source))
      guarded(view).getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect(view, body)

      sql("ALTER TABLE sjo_right SET TBLPROPERTIES ('delta.enableChangeDataFeed'='false')")
      sql("UPDATE sjo_right SET v='unseen'")
      sql("ALTER TABLE sjo_right SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      val gap = state
      intercept[IllegalStateException](guarded(view)).getMessage should include("INCREMENTAL STRICT")
      state shouldBe gap
    } finally spark.conf.unset(FeatureGate.StrictRepairEnabledKey)
  }
}
