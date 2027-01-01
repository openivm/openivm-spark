package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.streaming.StreamingQuery
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Fabric (#324). A lakehouse reports every view under an internal database, which is also its current database, so
  * a statement may name a view by that database or by a bare name. Each command must act on the view its catalog
  * row was published as, without stepping on a view of the same name in another schema.
  */
class FabricAliasedCommandNamesCdfSpec extends IvmParitySpecBase("fabric-aliased-command-names") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                  -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey         -> "false",
    FeatureGate.StreamingCheckpointArchiveUriKey -> new File(warehouseDir, "archive").toURI.toString
  )

  override def afterAll(): Unit =
    try if (spark != null) spark.streams.active.foreach(_.stop())
    finally super.afterAll()

  private val hash  = "0123456789abcdef0123456789abcdef"
  private val props = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')"

  private def stored(db: String): Option[MvMetadata] = MvCatalog.lookupStored(spark, TableIdentifier("mv", Some(db)))

  private def guarded(mv: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  /** Lakehouse schema `db` with `src` and the backed aggregate `mv` over it. Returns the internal database and the
    * query of `mv`.
    */
  private def published(db: String): (String, String) = {
    val internal = FabricLakehouseCatalog.schema(spark, db)
    sql(s"CREATE TABLE $db.src (id INT, k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $db.src VALUES (1,'a',10),(2,'b',20),(3,'a',30)")
    val body = s"SELECT k, SUM(v) AS total, COUNT(*) AS n FROM $db.src GROUP BY k"
    sql(s"CREATE MATERIALIZED VIEW $db.mv $props AS $body")
    stored(db).map(_.usesBackingDataTable) shouldBe Some(true)
    stored(internal) shouldBe None
    (internal, body)
  }

  it("refreshes a view named by its internal database under the row it was published with") {
    val (internal, body) = published("fac_ref")
    sql("INSERT INTO fac_ref.src VALUES (4,'c',5)")
    sql(s"REFRESH MATERIALIZED VIEW $internal.mv").collect()
    assertMvCorrect("fac_ref.mv", body)
    sql("DELETE FROM fac_ref.src WHERE id = 1")
    guarded(s"$internal.mv") shouldBe "incremental_executed"
    assertMvCorrect("fac_ref.mv", body)
    guarded("fac_ref.mv") shouldBe "no_pending_deltas"
    stored(internal) shouldBe None
  }

  it("refreshes a view by its bare name while the current database is the internal one") {
    val (internal, body) = published("fac_bare")
    sql("INSERT INTO fac_bare.src VALUES (4,'c',5)")
    spark.catalog.setCurrentDatabase(internal)
    try guarded("mv") shouldBe "incremental_executed"
    finally spark.catalog.setCurrentDatabase("default")
    assertMvCorrect("fac_bare.mv", body)
    stored(internal) shouldBe None
  }

  it("changes the refresh policy of a view named by its internal database") {
    val (internal, body) = published("fac_alter")
    sql(s"ALTER MATERIALIZED VIEW $internal.mv SET REFRESH POLICY FULL").collect()
    stored("fac_alter").map(_.refreshPolicy) shouldBe Some(RefreshPolicy.Full)
    sql(s"ALTER MATERIALIZED VIEW $internal.mv SET REFRESH POLICY AUTO").collect()
    stored("fac_alter").map(_.refreshPolicy) shouldBe Some(RefreshPolicy.Auto)
    sql("INSERT INTO fac_alter.src VALUES (4,'c',5)")
    guarded(s"$internal.mv")
    assertMvCorrect("fac_alter.mv", body)
    stored(internal) shouldBe None
  }

  it("replaces a view named by its internal database") {
    val (internal, _) = published("fac_cor")
    val changed       = "SELECT k, SUM(v) AS total, COUNT(*) AS n FROM fac_cor.src WHERE v > 10 GROUP BY k"
    sql(s"CREATE OR REPLACE MATERIALIZED VIEW $internal.mv $props AS $changed")
    stored("fac_cor").map(_.querySql).getOrElse(fail("no row")) should include("v > 10")
    stored(internal) shouldBe None
    assertMvCorrect("fac_cor.mv", changed)
    sql("INSERT INTO fac_cor.src VALUES (4,'c',50)")
    guarded(s"$internal.mv")
    assertMvCorrect("fac_cor.mv", changed)
  }

  it("drops a view named by its internal database and leaves a same-named view in another schema") {
    val (internal, _) = published("fac_drop")
    val (_, kept)     = published("fac_keep")
    sql(s"DROP MATERIALIZED VIEW $internal.mv").collect()
    stored("fac_drop") shouldBe None
    spark.catalog.tableExists("fac_drop.mv") shouldBe false
    spark.catalog.tableExists("fac_drop.mv__ivm_data") shouldBe false
    stored("fac_keep").map(_.name.database) shouldBe Some(Some("fac_keep"))
    assertMvCorrect("fac_keep.mv", kept)
  }

  it("identifies a cascade by the lakehouse's internal database until a rebuilt child is dropped directly") {
    val (internal, _) = published("fac_retired")
    sql("CREATE MATERIALIZED VIEW fac_retired.child AS SELECT k FROM fac_retired.mv")
    sql("DROP MATERIALIZED VIEW fac_retired.mv CASCADE")
    val dropped = intercept[OpenIvmCascadeDroppedException](guarded(s"$internal.child"))
    dropped.root should include("fac_retired.mv")
    sql("CREATE MATERIALIZED VIEW fac_retired.child AS SELECT k FROM fac_retired.src")
    assertMvCorrect("fac_retired.child", "SELECT k FROM fac_retired.src")
    sql(s"DROP MATERIALIZED VIEW $internal.child")
    sql(s"REFRESH MATERIALIZED VIEW fac_retired.child EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getString(0) shouldBe "absent"
  }

  it("still finds no view at an internal-database name nothing was published under") {
    val (internal, body) = published("fac_none")
    sql(s"REFRESH MATERIALIZED VIEW $internal.other EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getString(0) shouldBe "absent"
    intercept[Exception](sql(s"DROP MATERIALIZED VIEW $internal.other").collect())
    sql(s"DROP MATERIALIZED VIEW IF EXISTS $internal.other").collect()
    assertMvCorrect("fac_none.mv", body)
  }

  it("stops, resumes and drops a streaming table named by its internal database") {
    val internal = FabricLakehouseCatalog.schema(spark, "fac_st")
    sql("CREATE TABLE fac_st.src (id INT) USING DELTA").collect()
    def declare(target: String): String =
      s"CREATE STREAMING TABLE $target TBLPROPERTIES ('delta.enableChangeDataFeed'='true') " +
        "AS SELECT id FROM STREAM fac_st.src"
    def start(statement: String): StreamingQuery = {
      val id = sql(statement).head().getAs[String]("query_id")
      Option(spark.streams.get(id)).getOrElse(fail("The stream did not start"))
    }
    def ids: Seq[Int] = spark.table("fac_st.st").select("id").collect().map(_.getInt(0)).sorted.toSeq
    val first         = start(declare("fac_st.st"))
    sql("INSERT INTO fac_st.src VALUES (1)").collect()
    first.processAllAvailable()
    sql(s"ALTER STREAMING TABLE $internal.st STOP").collect()
    sql("INSERT INTO fac_st.src VALUES (2)").collect()
    val resumed = start(declare(s"$internal.st"))
    resumed.processAllAvailable()
    ids shouldBe Seq(1, 2)
    sql(s"DROP STREAMING TABLE $internal.st").collect()
    spark.catalog.tableExists("fac_st.st") shouldBe false
  }
}
