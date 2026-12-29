package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{EmptyGroupDelete, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StrictGroupedCountCdfSpec extends IvmParitySpecBase("strict-grouped-count") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  private def sameRows(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def publish(view: String, expected: String): Unit = {
    val path  = mvDataLocation(view)
    val start = mvDataVersion(view)
    def refresh() =
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
    refresh() shouldBe "incremental_executed"
    val end = mvDataVersion(view)
    end shouldBe start + 1
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    meta.refreshTypeName shouldBe "AGGREGATE_GROUP"
    meta.lastVersion shouldBe end
    assertMvCorrect(view, expected)

    val before = spark.read.format("delta").option("versionAsOf", start).load(path)
    val after  = spark.read.format("delta").option("versionAsOf", end).load(path)
    val feed = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1)
      .option("endingVersion", end)
      .load(path)
    feed.select("_commit_version").distinct().collect().toList shouldBe List(Row(end))
    def images(kinds: String) = feed.where(s"_change_type IN ($kinds)").selectExpr(after.columns.toSeq: _*)
    sameRows(images("'delete','update_preimage'"), before.exceptAll(after))
    sameRows(images("'insert','update_postimage'"), after.exceptAll(before))

    refresh() shouldBe "no_pending_deltas"
    mvDataVersion(view) shouldBe end
  }

  private def check(view: String, keys: String, measures: String, child: Boolean = false): Unit = {
    val table = s"${view}_src"
    val query = s"SELECT $keys, $measures FROM $table GROUP BY $keys"
    sql(s"CREATE TABLE $table (k INT, b STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $table VALUES (1,'a',10),(1,'a',NULL),(2,'x',20),(3,'s',50),(4,'b',9),(4,'b',0),(NULL,NULL,-1)")
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $query")
    if (child) sql(s"CREATE MATERIALIZED VIEW ${view}_copy $strict AS SELECT * FROM $view")

    sql(s"DELETE FROM $table WHERE k=2 OR k IS NULL OR (k=1 AND v=10) OR (k=4 AND v=9)")
    publish(view, query)
    if (child) {
      refreshMv(s"${view}_copy")
      assertMvCorrect(s"${view}_copy", query)
      sql(s"UPDATE $table SET k=2, b='x', v=8 WHERE k=4")
      sql(s"INSERT INTO $table VALUES (2,'x',NULL),(NULL,NULL,14),(1,'a',5)")
      publish(view, query)
      refreshMv(s"${view}_copy")
      assertMvCorrect(s"${view}_copy", query)
    }
  }

  it("deletes the last member using the COUNT(*) alias in the same commit as surviving groups") {
    check("sgc_star", "k", "COUNT(*) AS members")
  }

  it("publishes COUNT(*) and SUM to a STRICT child when groups disappear and return") {
    check("sgc_child", "k", "COUNT(*) AS n, SUM(v) AS total", child = true)
  }

  it("uses hidden cardinality when a surviving group's SUM becomes NULL or zero") {
    check("sgc_sum", "k", "SUM(v) AS total")
  }

  it("keeps composite groups whose nullable and conditional counts all become zero") {
    check(
      "sgc_cond",
      "k, b",
      "COUNT(v) AS nn, COUNT(CASE WHEN v > 0 THEN 1 END) AS pos, COUNT(CASE WHEN v < 0 THEN 1 END) AS neg"
    )
  }

  it("keeps a NULL group whose rows net to zero while other groups change") {
    Seq("sgc_null" -> "k", "sgc_nulls" -> "k, b").foreach { case (view, keys) =>
      val table = s"${view}_src"
      val query = s"SELECT $keys, COUNT(*) AS n FROM $table GROUP BY $keys"
      sql(s"CREATE TABLE $table (k INT, b STRING, v INT) USING DELTA")
      sql(s"INSERT INTO $table VALUES (NULL,NULL,1),(1,'a',1),(2,'x',1)")
      sql(s"CREATE MATERIALIZED VIEW $view $strict AS $query")
      sql(s"INSERT INTO $table VALUES (NULL,NULL,2),(1,'a',5)")
      sql(s"DELETE FROM $table WHERE k IS NULL AND v = 1")
      withClue(s"$view: ")(publish(view, query))
    }
  }

  it("folds a change to a stored NULL group into one commit that keeps deletion vectors") {
    val (table, view) = ("sgc_nulldv_src", "sgc_nulldv")
    val query         = s"SELECT k, b, COUNT(*) AS n FROM $table GROUP BY k, b"
    sql(s"CREATE TABLE $table (k INT, b STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $table VALUES (NULL,NULL,1),(1,'a',1),(2,'x',1)")
    val vectors  = "spark.databricks.delta.properties.defaults.enableDeletionVectors"
    val previous = spark.conf.getOption(vectors)
    spark.conf.set(vectors, "true")
    try sql(s"CREATE MATERIALIZED VIEW $view $strict AS $query")
    finally previous.fold(spark.conf.unset(vectors))(spark.conf.set(vectors, _))
    sql(s"INSERT INTO $table VALUES (NULL,NULL,2),(1,'a',5)")
    sql(s"DELETE FROM $table WHERE (k IS NULL AND v = 1) OR k = 2")
    val persistent = "spark.databricks.delta.merge.deletionVectors.persistent"
    val prior      = spark.conf.getOption(persistent)
    spark.conf.set(persistent, "true")
    try publish(view, query)
    finally prior.fold(spark.conf.unset(persistent))(spark.conf.set(persistent, _))
    DeltaLog.forTable(spark, mvDataLocation(view)).update().allFiles.where("deletionVector IS NOT NULL").count() should
      be > 0L
  }

  it("folds supplementary cleanup for matched, unseen and untouched keys without treating NULL as zero") {
    val target = "`sgc_fallback`"
    val path   = s"$warehouseDir/sgc_stage"
    sql(s"CREATE TABLE $target (k INT, n BIGINT) USING DELTA")
    sql(s"INSERT INTO $target VALUES (1,1),(2,0),(3,3),(6,NULL)")
    val stage = s"""CREATE OR REPLACE TABLE delta.`$path` USING DELTA AS
                   |SELECT * FROM VALUES (1,1L,-1),(3,1L,-1),(4,1L,1),(4,1L,-1),(5,1L,1)
                   |AS signed(k,n,openivm_multiplicity)""".stripMargin
    val merge = s"""WITH refresh_cte AS (
                   |select k, sum(openivm_multiplicity * n) as n from delta.`$path` group by k)
                   |MERGE INTO $target v USING refresh_cte d ON v.k IS NOT DISTINCT FROM d.k
                   |WHEN MATCHED THEN UPDATE SET n = COALESCE(v.n + d.n, v.n, d.n)
                   |WHEN NOT MATCHED THEN INSERT (k, n) VALUES (d.k, d.n)""".stripMargin
    val fold = EmptyGroupDelete
      .fold(spark.sessionState.sqlParser, Seq(stage, merge), TableIdentifier("sgc_fallback"), Some("n"))
      .get
    spark.sql(stage)
    val start = sql(s"DESCRIBE HISTORY $target").head().getAs[Long]("version")
    sql(fold.staleRows).count() shouldBe 1L
    sql(fold.stale)
    sql(s"DESCRIBE HISTORY $target").where(s"version > $start").select("operation").collect().toList shouldBe
      List(Row("MERGE"))
    assertMvCorrect(target, "SELECT * FROM VALUES (3,2L),(5,1L),(6,NULL) AS expected(k,n)")

    sql(s"INSERT INTO $target VALUES (NULL, 2)")
    sql(fold.unmatchedRow).count() shouldBe 1L
    sql(s"INSERT INTO delta.`$path` VALUES (NULL, 1L, 1), (NULL, 1L, -1)")
    sql(fold.unmatchedRow).count() shouldBe 0L
    sql(fold.unmatchedGroup).count() shouldBe 0L
    sql(s"DELETE FROM $target WHERE k IS NULL")
    sql(fold.unmatchedGroup).count() shouldBe 1L
  }
}
