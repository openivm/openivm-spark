package org.openivm.spark.common.rocksdb

import java.io.File

import org.openivm.spark.commands.{CdfAgeFixture, MaterializedViewLifecycle}
import org.openivm.spark.common.{
  CdfChangeAvailability,
  CdfChangeBatch,
  CdfWatermarkCatalog,
  DeltaCommitClassifier,
  FeatureGate,
  MvCatalog,
  MvMetadata
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CdfRetentionAgeSpec extends IvmParitySpecBase("cdf-retention-age") with CdfMode with CdfAgeFixture {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.NoopFastExitEnabledKey   -> "false"
  )

  private val hash        = "3f1c5e7a9b2d4f6e8a0c1e3b5d7f9a2c"
  private val Incremental = "incremental_executed" -> ""

  private def aggregate(src: String): String  = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY k"
  private def projection(src: String): String = s"SELECT k, v FROM $src WHERE v > 0"

  private def create(mv: String, query: String, policy: String = ""): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash') " +
        s"$policy AS $query"
    ).collect()

  private def guarded(mv: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> Option(row.getAs[String]("reason")).getOrElse("")
  }

  private def meta(mv: String): MvMetadata =
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv))
      .getOrElse(fail(s"Missing MV $mv"))

  private def latest(table: String): Long = DeltaCommitClassifier.latestVersion(spark, table)

  private def cursor(mv: String): Option[Long] = CdfWatermarkCatalog.get(spark, mv, meta(mv).sourceTables.head)

  Seq(false, true).foreach { optimize =>
    it(s"keeps AUTO and STRICT children incremental after an aggregate parent ages (OPTIMIZE: $optimize)") {
      val prefix   = s"cra_chain_$optimize"
      val source   = s"${prefix}_src"
      val parent   = s"${prefix}_parent"
      val query    = aggregate(source)
      val children = Seq(s"${prefix}_auto" -> "AUTO", s"${prefix}_strict" -> "INCREMENTAL STRICT")
      sql(s"CREATE TABLE $source (k STRING, v INT) USING DELTA")
      sql(s"INSERT INTO $source VALUES ('a',10), ('b',20), ('a',30)")
      create(parent, query, "REFRESH POLICY INCREMENTAL STRICT")
      children.foreach { case (child, policy) =>
        create(child, s"SELECT k, s FROM $parent WHERE s > 25", s"REFRESH POLICY $policy")
      }
      def advance(row: String): Unit = {
        sql(s"INSERT INTO $source VALUES $row")
        guarded(parent)._1 shouldBe "incremental_executed"
        assertMvCorrect(parent, query)
        children.foreach { case (child, _) =>
          guarded(child)._1 shouldBe "incremental_executed"
          assertMvCorrect(child, s"SELECT k, s FROM ($query) p WHERE s > 25")
          cursor(child) shouldBe Some(mvDataVersion(parent))
        }
      }
      advance("('c',40)")
      val location = mvDataLocation(parent)
      if (optimize) {
        val original = mvDataVersion(parent)
        spark.sql(s"OPTIMIZE delta.`$location`").collect()
        mvDataVersion(parent) should be > original
      }
      ageCommits(location)
      advance("('a',-20)")
      advance("('d',60)")
    }
  }

  it("joins two signed inputs without reopening either aged previous version") {
    val query = "SELECT l.id, l.v, r.k FROM cra_left l INNER JOIN cra_right r ON l.id=r.id"
    sql("CREATE TABLE cra_left (id INT, v INT) USING DELTA")
    sql("CREATE TABLE cra_right (id INT, k INT) USING DELTA")
    sql("INSERT INTO cra_left VALUES (1,10), (1,11), (2,20)")
    sql("INSERT INTO cra_right VALUES (1,100), (1,101), (2,200)")
    create("cra_both", query, "REFRESH POLICY INCREMENTAL STRICT")
    sql("UPDATE cra_left SET v=12 WHERE v=10")
    sql("UPDATE cra_right SET k=102 WHERE k=100")
    ageCommits("cra_left")
    ageCommits("cra_right")
    sql("INSERT INTO cra_left VALUES (3,30)")
    sql("INSERT INTO cra_right VALUES (3,300)")
    guarded("cra_both")._1 shouldBe "incremental_executed"
    assertMvCorrect("cra_both", query)
    meta("cra_both").sourceTables.foreach { source =>
      CdfWatermarkCatalog.get(spark, "cra_both", source) shouldBe Some(latest(source))
    }
  }

  it("keeps AUTO aggregate and projection feeds incremental past retention") {
    sql("CREATE TABLE cra_auto_src (k INT, v INT) USING DELTA")
    sql("INSERT INTO cra_auto_src VALUES (1, 10), (2, 20)")
    val views = Seq("cra_auto_agg" -> aggregate("cra_auto_src"), "cra_auto_proj" -> projection("cra_auto_src"))
    create("cra_auto_agg", aggregate("cra_auto_src"))
    create("cra_auto_proj", projection("cra_auto_src"), "REFRESH POLICY AUTO")
    val consumed = latest("cra_auto_src")
    sql("INSERT INTO cra_auto_src VALUES (3, 30)")
    ageCommits("cra_auto_src")
    sql("INSERT INTO cra_auto_src VALUES (4, 40)")

    checkNativeReader("cra_auto_src", consumed + 1L)
    views.foreach { case (mv, query) =>
      val expected =
        if (mv == "cra_auto_proj") "incremental_executed" -> "direct_cdf_projection_append" else Incremental
      guarded(mv) shouldBe expected
      assertMvCorrect(mv, query)
      cursor(mv) shouldBe Some(latest("cra_auto_src"))
    }

    // The oldest unread commit is recent again, so the refresh reads only the new changes.
    sql("INSERT INTO cra_auto_src VALUES (1, 5)")
    sql("UPDATE cra_auto_src SET v = v + 1 WHERE k = 2")
    views.foreach { case (mv, query) =>
      val expected = if (mv == "cra_auto_proj") "incremental_executed" -> "projection_cdf_net" else Incremental
      guarded(mv) shouldBe expected
      assertMvCorrect(mv, query)
      cursor(mv) shouldBe Some(latest("cra_auto_src"))
    }
  }

  it("keeps STRICT aggregate and projection changes incremental past retention") {
    sql("CREATE TABLE cra_strict_src (k INT, v INT) USING DELTA")
    sql("INSERT INTO cra_strict_src VALUES (1, 10), (2, 20)")
    val views = Seq("cra_strict" -> aggregate("cra_strict_src"), "cra_strict_proj" -> projection("cra_strict_src"))
    views.foreach { case (mv, query) => create(mv, query, "REFRESH POLICY INCREMENTAL STRICT") }
    val consumed = latest("cra_strict_src")
    sql("UPDATE cra_strict_src SET v = v + 1 WHERE k = 1")
    ageCommits("cra_strict_src")
    sql("INSERT INTO cra_strict_src VALUES (4, 40)")

    checkNativeReader("cra_strict_src", consumed + 1L)
    val source = meta("cra_strict").sourceTables.head
    CdfChangeAvailability.unavailableReasons(
      spark,
      Seq(CdfChangeBatch(source, consumed, latest(source)))
    ) shouldBe empty
    views.foreach { case (mv, query) =>
      val expected = if (mv == "cra_strict_proj") "incremental_executed" -> "projection_cdf_net" else Incremental
      guarded(mv) shouldBe expected
      assertMvCorrect(mv, query)
      cursor(mv) shouldBe Some(latest("cra_strict_src"))
    }

    sql("INSERT INTO cra_strict_src VALUES (1, 5)")
    sql("DELETE FROM cra_strict_src WHERE k = 2")
    guarded("cra_strict") shouldBe Incremental
    assertMvCorrect("cra_strict", aggregate("cra_strict_src"))
    cursor("cra_strict") shouldBe Some(latest("cra_strict_src"))
  }

  it("keeps an INCREMENTAL STRICT view incremental when its only unread commit is the latest one") {
    sql("CREATE TABLE cra_head_src (k INT, v INT) USING DELTA")
    sql("INSERT INTO cra_head_src VALUES (1, 10), (2, 20)")
    create("cra_head", aggregate("cra_head_src"), "REFRESH POLICY INCREMENTAL STRICT")
    sql("INSERT INTO cra_head_src VALUES (3, 30)")
    ageCommits("cra_head_src")

    // Delta reads the latest version at any age.
    guarded("cra_head") shouldBe Incremental
    assertMvCorrect("cra_head", aggregate("cra_head_src"))
    cursor("cra_head") shouldBe Some(latest("cra_head_src"))
  }

  it("keeps an INCREMENTAL STRICT view incremental within a longer source retention") {
    sql(
      "CREATE TABLE cra_long_src (k INT, v INT) USING DELTA " +
        "TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 30 days')"
    )
    sql("INSERT INTO cra_long_src VALUES (1, 10), (2, 20)")
    create("cra_long", aggregate("cra_long_src"), "REFRESH POLICY INCREMENTAL STRICT")
    sql("INSERT INTO cra_long_src VALUES (3, 30)")
    ageCommits("cra_long_src")
    sql("INSERT INTO cra_long_src VALUES (4, 40)")

    guarded("cra_long") shouldBe Incremental
    assertMvCorrect("cra_long", aggregate("cra_long_src"))
    cursor("cra_long") shouldBe Some(latest("cra_long_src"))
  }

  /** Leaves `src` with an unread OPTIMIZE that is past the retention and a later property change. */
  private def expireDataFreeRange(src: String): Long = {
    val consumed = latest(src)
    sql(s"OPTIMIZE $src").collect()
    latest(src) shouldBe consumed + 1L
    ageCommits(src)
    sql(s"ALTER TABLE $src SET TBLPROPERTIES ('cra.touched' = 'true')")
    consumed
  }

  it("keeps an empty AUTO feed past retention incremental without the no-op exit") {
    sql("CREATE TABLE cra_idle_src (k INT, v INT) USING DELTA")
    sql("INSERT INTO cra_idle_src VALUES (1, 10)")
    sql("INSERT INTO cra_idle_src VALUES (2, 20)")
    create("cra_idle", aggregate("cra_idle_src"))
    val consumed = expireDataFreeRange("cra_idle_src")

    checkNativeReader("cra_idle_src", consumed + 1L)
    guarded("cra_idle") shouldBe Incremental
    assertMvCorrect("cra_idle", aggregate("cra_idle_src"))
    cursor("cra_idle") shouldBe Some(latest("cra_idle_src"))

    sql("INSERT INTO cra_idle_src VALUES (1, 5)")
    sql("INSERT INTO cra_idle_src VALUES (3, 30)")
    guarded("cra_idle") shouldBe Incremental
    assertMvCorrect("cra_idle", aggregate("cra_idle_src"))
  }

  it("lets the no-op exit consume a pending range past the retention that changed no data") {
    restartSpark(extraSparkConf + (FeatureGate.NoopFastExitEnabledKey -> "true"))
    try {
      sql("CREATE TABLE cra_noop_src (k INT, v INT) USING DELTA")
      sql("INSERT INTO cra_noop_src VALUES (1, 10)")
      sql("INSERT INTO cra_noop_src VALUES (2, 20)")
      create("cra_noop", aggregate("cra_noop_src"), "REFRESH POLICY INCREMENTAL STRICT")
      val consumed = expireDataFreeRange("cra_noop_src")
      checkNativeReader("cra_noop_src", consumed + 1L)

      val version = mvDataVersion("cra_noop")
      guarded("cra_noop") shouldBe ("noop_fast_exit" -> "")
      mvDataVersion("cra_noop") shouldBe version
      assertMvCorrect("cra_noop", aggregate("cra_noop_src"))
      cursor("cra_noop") shouldBe Some(latest("cra_noop_src"))

      sql("INSERT INTO cra_noop_src VALUES (1, 5)")
      sql("INSERT INTO cra_noop_src VALUES (3, 30)")
      guarded("cra_noop") shouldBe Incremental
      assertMvCorrect("cra_noop", aggregate("cra_noop_src"))
    } finally restartSpark(extraSparkConf)
  }
}
