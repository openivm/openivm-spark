package org.openivm.spark.commands

import java.io.File
import java.util.concurrent.atomic.AtomicInteger

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.types.{DecimalType, DoubleType, IntegerType}
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshPolicy}
import org.openivm.spark.compiler.SparkExpressionPrepass
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.matching.Regex

/** A Delta source with type widening widens a column in place, by ALTER COLUMN ... TYPE or a schema-evolving write.
  * A view that does not read the column stays incremental across it. Under INCREMENTAL STRICT one that reads it refuses
  * with INCOMPATIBLE_VIEW_SCHEMA_CHANGE and keeps its rows until REFRESH ... FULL rebuilds it in place with the column's
  * new type (#476). AUTO and INCREMENTAL rebuild it that way at their next refresh.
  */
class TypeWideningCdfSpec extends IvmParitySpecBase("type-widening") with CdfMode {
  // One state location for the views in a lakehouse and outside it, which #473 otherwise keeps apart.
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString
  )

  private val hash = "8c1d4e7f2a5b4c6d9e0f1a2b3c4d5e6f"

  private def create(view: String, policy: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash') " +
        s"REFRESH POLICY $policy AS $query"
    ).collect()

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def refreshed(view: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> row.getAs[String]("reason")
  }

  private def types(rows: org.apache.spark.sql.DataFrame) = rows.schema.fields.toSeq.map(f => f.name -> f.dataType)

  private def source(name: String): Unit = {
    sql(s"CREATE TABLE $name (id INT, g STRING, a SMALLINT) USING DELTA")
    sql(s"INSERT INTO $name VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30)")
  }

  // A write the views have not read, the commit that enables type widening, the widening and a value only the wider
  // type holds, all in the views' next refresh.
  private def widen(name: String): Unit = {
    sql(s"INSERT INTO $name VALUES (4, 'b', 40)")
    sql(s"ALTER TABLE $name SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')")
    sql(s"ALTER TABLE $name ALTER COLUMN a TYPE INT")
    sql(s"INSERT INTO $name VALUES (5, 'a', 50000)")
  }

  private val ExactAverage = """openivm_decimal_average\((.+?), (.+?), '[^']*'\)""".r

  private def meta(view: String) = MvCatalog.lookup(spark, TableIdentifier(view)).get

  private def stored(view: String, column: String) =
    spark.read.format("delta").load(meta(view).location).schema(column).dataType

  /** Puts `view` in the state an earlier build left: a recorded projection that derives its DECIMAL AVG in DOUBLE, a
    * backing table that holds that projection's rows and a public view over it (#343).
    */
  private def recordedByEarlierBuild(view: String): Unit = {
    val current  = meta(view)
    val recorded = current.properties(SparkExpressionPrepass.RestoredInitialLoadProperty)
    val earlier = ExactAverage.replaceAllIn(
      recorded,
      m =>
        Regex.quoteReplacement(
          s"CASE WHEN (${m.group(2)}) > (0) THEN (CAST(${m.group(1)} AS DOUBLE) / CAST(${m.group(2)} AS DOUBLE)) " +
            "ELSE CAST(NULL AS DOUBLE) END"
        )
    )
    earlier should not be recorded
    val publicSchema = spark.table(view).schema
    spark.sql(earlier).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(current.location)
    val older = current.copy(
      lastVersion = DeltaLog.forTable(spark, new Path(current.location)).update().version,
      properties = current.properties + (SparkExpressionPrepass.RestoredInitialLoadProperty -> earlier)
    )
    MvCatalog.upsert(spark, older)
    RefreshPolicyTransition.publishView(spark, TableIdentifier(view), older, publicSchema)
    stored(view, "m") shouldBe DoubleType
  }

  it("keeps views that do not read a widened column incremental across the widening") {
    source("twd_src")
    sql("CREATE TABLE twd_dim (g STRING, label STRING) USING DELTA")
    sql("INSERT INTO twd_dim VALUES ('a', 'A'), ('b', 'B')")
    val views = Seq(
      "twd_ids"    -> "SELECT id, g FROM twd_src",
      "twd_counts" -> "SELECT g, COUNT(*) AS n FROM twd_src GROUP BY g",
      "twd_labels" -> "SELECT s.id, d.label FROM twd_src s JOIN twd_dim d ON s.g = d.g"
    )
    views.foreach { case (view, query) => create(view, "INCREMENTAL STRICT", query) }
    widen("twd_src")
    sql("UPDATE twd_src SET g = 'b' WHERE id = 1")
    def refreshed(): Unit = views.foreach { case (view, query) =>
      withClue(s"$view: ") {
        refresh(view) shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
    refreshed()
    sql("DELETE FROM twd_src WHERE id = 2")
    sql("INSERT INTO twd_src VALUES (6, 'a', 60000)")
    refreshed()
  }

  it("keeps a view that does not read a widened column incremental across a schema-evolving append") {
    sql(
      "CREATE TABLE twd_ms (id INT, g STRING, a SMALLINT) USING DELTA " +
        "TBLPROPERTIES ('delta.enableTypeWidening' = 'true')"
    )
    sql("INSERT INTO twd_ms VALUES (1, 'a', 10), (2, 'b', 20)")
    create("twd_ms_ids", "INCREMENTAL STRICT", "SELECT id, g FROM twd_ms")
    sql("INSERT INTO twd_ms VALUES (3, 'a', 30)")
    spark
      .sql("SELECT 4 AS id, 'b' AS g, 70000 AS a")
      .write
      .format("delta")
      .mode("append")
      .option("mergeSchema", "true")
      .saveAsTable("twd_ms")
    spark.table("twd_ms").schema("a").dataType shouldBe IntegerType
    refresh("twd_ms_ids") shouldBe "incremental_executed"
    assertMvCorrect("twd_ms_ids", "SELECT id, g FROM twd_ms")
  }

  it("refuses STRICT views that read a widened column until REFRESH ... FULL, and rebuilds AUTO and INCREMENTAL ones") {
    source("twd_rd")
    val readers = Seq(
      ("twd_sums", RefreshPolicy.IncrementalStrict, "SELECT g, SUM(a) AS total FROM twd_rd GROUP BY g"),
      ("twd_tops", RefreshPolicy.Auto, "SELECT g, MAX(a) AS top, COUNT(*) AS n FROM twd_rd GROUP BY g"),
      ("twd_amounts", RefreshPolicy.Incremental, "SELECT id, a FROM twd_rd")
    )
    readers.foreach { case (view, policy, query) => create(view, policy.sql, query) }
    // A refresh before the widening, so the next one proves the rows of a view that a STRING column feeds.
    sql("INSERT INTO twd_rd VALUES (7, 'b', 7)")
    readers.foreach { case (view, _, _) => withClue(s"$view: ")(refresh(view) shouldBe "incremental_executed") }
    widen("twd_rd")
    readers.foreach { case (view, policy, query) =>
      withClue(s"$view: ") {
        if (policy == RefreshPolicy.IncrementalStrict) {
          val before  = spark.table(view).collect().toSet
          val refused = intercept[AnalysisException](refreshMv(view)).getMessage
          refused should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
          refused should include(s"REFRESH MATERIALIZED VIEW `$view` FULL")
          spark.table(view).collect().toSet shouldBe before
          sql(s"REFRESH MATERIALIZED VIEW $view FULL").collect()
        } else refreshed(view) shouldBe ("full_refresh_executed" -> "source_schema_changed")
        types(spark.table(view)) shouldBe types(spark.sql(query))
        MvCatalog.lookup(spark, TableIdentifier(view)).get.refreshPolicy shouldBe policy
        assertMvCorrect(view, query)
      }
    }
    sql("INSERT INTO twd_rd VALUES (6, 'b', 90000)")
    sql("UPDATE twd_rd SET a = 70000 WHERE id = 1")
    readers.foreach { case (view, _, query) =>
      withClue(s"$view: ") {
        refresh(view) shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  it("refreshes a FULL view that reads a widened column with its new type, and the views that read it follow") {
    source("twd_fl")
    val query = "SELECT g, MIN(a) AS low FROM twd_fl GROUP BY g"
    create("twd_lows", "FULL", query)
    create("twd_low_gs", "INCREMENTAL STRICT", "SELECT g FROM twd_lows")
    widen("twd_fl")
    sql("INSERT INTO twd_fl VALUES (6, 'c', 40000)")
    refreshMv("twd_lows")
    spark.table("twd_lows").schema("low").dataType shouldBe IntegerType
    assertMvCorrect("twd_lows", query)
    refresh("twd_low_gs") shouldBe "incremental_executed"
    assertMvCorrect("twd_low_gs", "SELECT g FROM twd_lows")
  }

  it("rebuilds a view that reads a column a whole-table replacement widened, and keeps one that does not incremental") {
    source("twd_rp")
    val tops = "SELECT g, MAX(a) AS top FROM twd_rp GROUP BY g"
    val ids  = "SELECT id, g FROM twd_rp"
    create("twd_rp_tops", "AUTO", tops)
    create("twd_rp_ids", "AUTO", ids)
    sql("INSERT INTO twd_rp VALUES (4, 'b', 40)")
    Seq("twd_rp_tops", "twd_rp_ids").foreach(view => refresh(view) shouldBe "incremental_executed")
    spark
      .sql("SELECT id, g, CAST(a AS INT) AS a FROM twd_rp")
      .union(spark.sql("SELECT 5 AS id, 'b' AS g, 60000 AS a"))
      .write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
      .saveAsTable("twd_rp")
    // A view that doesn't read `a` reads the replacement as the difference of its rows (#478).
    refresh("twd_rp_ids") shouldBe "incremental_executed"
    assertMvCorrect("twd_rp_ids", ids)
    // AUTO rebuilds the one that reads it at its next refresh, with the column's new type.
    refreshed("twd_rp_tops") shouldBe ("full_refresh_executed" -> "source_schema_changed")
    spark.table("twd_rp_tops").schema("top").dataType shouldBe IntegerType
    assertMvCorrect("twd_rp_tops", tops)
  }

  it("rebuilds a view in a lakehouse schema that reads a widened column in place") {
    sql(s"CREATE DATABASE twd_lk LOCATION 'file:${new File(warehouseDir, "twd_house").getAbsolutePath}/Tables/twd_lk'")
    source("twd_lk.src")
    val query = "SELECT g, MAX(a) AS top FROM twd_lk.src GROUP BY g"
    create("twd_lk.tops", "INCREMENTAL STRICT", query)
    widen("twd_lk.src")
    intercept[AnalysisException](refreshMv("twd_lk.tops")).getMessage should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
    sql("REFRESH MATERIALIZED VIEW twd_lk.tops FULL").collect()
    spark.table("twd_lk.tops").schema("top").dataType shouldBe IntegerType
    sql("INSERT INTO twd_lk.src VALUES (6, 'b', 80000)")
    refresh("twd_lk.tops") shouldBe "incremental_executed"
    assertMvCorrect("twd_lk.tops", query)
  }

  it("rebuilds once on REFRESH ... FULL a widened view whose projection an earlier build recorded") {
    sql("CREATE TABLE twd_pj (id INT, g STRING, a SMALLINT, v DECIMAL(18,2)) USING DELTA")
    sql("INSERT INTO twd_pj VALUES (1, 'a', 10, 1.50), (2, 'b', 20, 2.25), (3, 'a', 30, 4.00)")
    val view  = "twd_pj_tops"
    val query = "SELECT g, MAX(a) AS top, AVG(v) AS m FROM twd_pj GROUP BY g"
    create(view, "AUTO", query)
    recordedByEarlierBuild(view)
    sql("ALTER TABLE twd_pj SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')")
    sql("ALTER TABLE twd_pj ALTER COLUMN a TYPE INT")
    sql("INSERT INTO twd_pj VALUES (4, 'b', 50000, 1.25)")
    // One recompute rebuilds both the projection and the widened column.
    val recomputes = new AtomicInteger
    CommandConcurrencyInjection.withBeforeRefreshCapture { recomputes.incrementAndGet(); () }(
      sql(s"REFRESH MATERIALIZED VIEW $view FULL").collect()
    )
    recomputes.get shouldBe 1
    types(spark.table(view)) shouldBe types(spark.sql(query))
    stored(view, "m") shouldBe DecimalType(22, 6)
    meta(view).properties(SparkExpressionPrepass.RestoredInitialLoadProperty) should include("openivm_decimal_average")
    meta(view).refreshPolicy shouldBe RefreshPolicy.Auto
    assertMvCorrect(view, query)
    sql("INSERT INTO twd_pj VALUES (5, 'a', 70000, 3.75)")
    refresh(view) shouldBe "incremental_executed"
    assertMvCorrect(view, query)
  }

  it("keeps a view that reads only unchanged columns of a projection REFRESH ... FULL retyped following it (#492)") {
    source("twd_pr")
    val rows = "SELECT id, g, a FROM twd_pr"
    val keys = "SELECT id, g FROM twd_pr_rows"
    create("twd_pr_rows", "INCREMENTAL STRICT", rows)
    create("twd_pr_keys", "INCREMENTAL STRICT", keys)
    meta("twd_pr_rows").usesBackingDataTable shouldBe false
    widen("twd_pr")
    intercept[AnalysisException](refreshMv("twd_pr_rows")).getMessage should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
    sql("REFRESH MATERIALIZED VIEW twd_pr_rows FULL").collect()
    stored("twd_pr_rows", "a") shouldBe IntegerType
    refresh("twd_pr_keys") shouldBe "incremental_executed"
    assertMvCorrect("twd_pr_keys", keys)
    sql("INSERT INTO twd_pr VALUES (6, 'c', 60000)")
    Seq("twd_pr_rows" -> rows, "twd_pr_keys" -> keys).foreach { case (view, query) =>
      withClue(s"$view: ") {
        refresh(view) shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }
}
