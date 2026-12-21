package org.openivm.spark.parity

import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  FeatureGate,
  MvCatalog,
  RefreshProfileCatalog,
  RefreshTypeCode,
  RetainedDeltaRows
}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

abstract class ProjectionSnapshotCascadeScenarios extends IvmParitySpecBase("projection-snapshot-cascade") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                -> "true",
    FeatureGate.StreamingCheckpointArchiveUriKey -> new java.io.File(warehouseDir, "archive").toURI.toString
  )

  it("publishes both signs when a lookup behind a CTE acquires and loses its first match") {
    sql("CREATE TABLE psc_lines (id INT, rev INT, dept INT) USING DELTA")
    sql("CREATE TABLE psc_depts (dept INT, tag STRING) USING DELTA")
    sql("CREATE TABLE psc_ratings (id INT, rev INT, score INT) USING DELTA")
    sql("CREATE TABLE psc_notes (id INT, rev INT, note STRING) USING DELTA")
    sql("INSERT INTO psc_lines VALUES (1,1,9),(1,1,9),(2,1,9),(3,NULL,8)")
    sql("INSERT INTO psc_depts VALUES (9,'n'),(9,'n'),(8,NULL)")
    sql("INSERT INTO psc_ratings VALUES (1,1,3),(2,1,4)")
    sql("INSERT INTO psc_notes VALUES (2,1,'stable'),(3,NULL,'no')")
    val body = """WITH tags AS (SELECT DISTINCT dept, tag FROM psc_depts WHERE tag IS NOT NULL),
                 |notes AS (SELECT id, rev, note FROM psc_notes)
                 |SELECT f.id, f.rev, d.tag, CASE WHEN r.score > 3 THEN 1 ELSE 0 END AS rated, n.note
                 |FROM psc_lines f LEFT JOIN tags d ON f.dept=d.dept
                 |LEFT JOIN psc_ratings r ON f.id=r.id AND f.rev=r.rev
                 |LEFT JOIN notes n ON f.id=n.id AND f.rev=n.rev""".stripMargin
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE MATERIALIZED VIEW psc_enriched $policy AS $body")
    sql(s"CREATE MATERIALIZED VIEW psc_copy $policy AS SELECT id, note FROM psc_enriched")
    def check(): Unit = {
      refreshMv("psc_enriched")
      refreshMv("psc_copy")
      assertMvCorrect("psc_enriched", body)
      assertMvCorrect("psc_copy", s"SELECT id, note FROM ($body) q")
    }
    sql("INSERT INTO psc_notes VALUES (1,1,'late')")
    check()
    sql("DELETE FROM psc_notes WHERE id=1")
    check()
  }

  it("replaces affected projection rows before publishing the signed cascade") {
    sql("CREATE DATABASE psc_views")
    sql("CREATE TABLE psc_facts (id INT, dim_id INT, amount INT) USING DELTA")
    sql("CREATE TABLE psc_dim (id INT, label STRING) USING DELTA")
    sql("CREATE TABLE psc_enabled (id INT) USING DELTA")
    sql("INSERT INTO psc_facts VALUES (1, 10, 5), (2, 20, 9), (3, 30, 4), (4, NULL, 2)")
    sql("INSERT INTO psc_dim VALUES (10, 'old'), (10, 'old'), (30, 'untouched')")
    sql("INSERT INTO psc_enabled VALUES (1), (2), (3), (4), (5), (6)")
    val body = """WITH projected AS (
                 |  SELECT f.id, f.amount, d.label
                 |  FROM psc_facts f LEFT JOIN (SELECT DISTINCT id, label FROM psc_dim) d ON f.dim_id = d.id
                 |)
                 |SELECT p.id, p.amount, p.label FROM projected p JOIN psc_enabled e ON p.id = e.id""".stripMargin
    val parent = "psc_views.psc_parent"
    val child  = "psc_views.psc_child"
    sql(s"CREATE MATERIALIZED VIEW $parent REFRESH POLICY INCREMENTAL STRICT AS $body")
    sql(s"CREATE MATERIALIZED VIEW $child REFRESH POLICY INCREMENTAL STRICT AS SELECT id, label FROM $parent")
    val id = spark.sessionState.sqlParser.parseTableIdentifier(parent)
    MvCatalog.lookup(spark, id).get.refreshType shouldBe RefreshTypeCode.SimpleProjection
    val dry = sql(s"SHOW REFRESH SQL FOR CREATE MATERIALIZED VIEW ${parent}_dry AS $body").head().getString(0)
    dry should include("CREATE TABLE `openivm_old_psc_parent_dry` USING DELTA AS")
    dry should include("DROP TABLE IF EXISTS `openivm_old_psc_parent_dry`")
    dry should include("EXCEPT ALL")

    def assertParity(): Unit = {
      assertMvCorrect(parent, body)
      assertMvCorrect(child, s"SELECT id, label FROM ($body) p")
    }

    def refreshBoth(): Unit = {
      Seq(parent, child).foreach { mv =>
        RefreshProfileCatalog.removeAll(spark)
        refreshMv(mv)
        RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
      }
      assertParity()
    }

    assertParity()
    sql("UPDATE psc_facts SET amount = 6 WHERE id = 1")
    sql("DELETE FROM psc_facts WHERE id = 4")
    sql("INSERT INTO psc_facts VALUES (5, 40, 8)")
    sql("DELETE FROM psc_dim WHERE id = 10")
    sql("INSERT INTO psc_dim VALUES (20, 'added'), (40, 'new')")
    refreshBoth()

    sql("INSERT INTO psc_dim VALUES (10, 'restored')")
    sql("UPDATE psc_dim SET label = 'changed' WHERE id = 20")
    sql("DELETE FROM psc_facts WHERE id = 5")
    sql("INSERT INTO psc_facts VALUES (6, NULL, 3)")
    refreshBoth()
  }

  for ((reader, skip) <- Seq("cdf" -> false, "cdf" -> true, "log" -> true))
    it(s"guards both signs of raw winner text for ordinary children ($reader, skip=$skip)") {
      val prefix = s"psc_winner_${modeLabel}_${reader}_$skip"
      val src    = s"${prefix}_src"
      val parent = s"${prefix}_mv"
      val child  = s"${prefix}_copy"
      def create(view: String, body: String): Unit =
        sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body").collect()
      spark.sql(
        s"CREATE TABLE $src (part INT, stamp INT, id INT, note STRING) USING DELTA " +
          "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
      )
      sql(s"INSERT INTO $src VALUES (1,1,1,'a')")
      val input = s"default.$src WITH ('changeFeedMode'='$reader','skipChangeCommits'='$skip')"
      create(
        parent,
        s"""WITH p AS (SELECT max(part) AS part FROM $input),
        | s AS (SELECT a.part, max(a.stamp) AS stamp FROM $input a
        | JOIN p ON a.part=p.part GROUP BY a.part)
        | SELECT DISTINCT t.id,t.note FROM $input t JOIN s ON t.part=s.part AND t.stamp=s.stamp
        | WHERE t.id > 0""".stripMargin
      )
      val id = spark.sessionState.sqlParser.parseTableIdentifier(parent)
      def progress = {
        val meta = MvCatalog.lookup(spark, id).get
        (
          meta,
          mvDataVersion(parent),
          CdfWatermarkCatalog.getAll(spark, parent, meta.sourceTables),
          RetainedDeltaRows.pending(spark, parent)
        )
      }
      val copy = s"SELECT id,hex(note) AS note FROM $parent"
      def rejected(): Unit = {
        val before = progress
        intercept[IllegalArgumentException](refreshMv(parent)).getMessage should include("ordinary child")
        progress shouldBe before
        assertMvCorrect(child, copy)
      }
      create(child, copy)
      sql(s"INSERT INTO $src VALUES (1,1,2,'b')")
      refreshMv(parent)
      refreshMv(child)
      assertMvCorrect(child, copy)
      sql(s"INSERT INTO $src VALUES (1,1,3,CAST(X'80' AS STRING))")
      rejected()
      sql(s"DROP MATERIALIZED VIEW $child")
      refreshMv(parent)
      assertMvCorrect(parent, s"SELECT id,note FROM $src")
      create(child, copy)
      sql(s"INSERT OVERWRITE TABLE $src VALUES (1,1,4,'d')")
      rejected()
    }
}

class ProjectionSnapshotCascadeSpec    extends ProjectionSnapshotCascadeScenarios with InterceptMode
class ProjectionSnapshotCascadeCdfSpec extends ProjectionSnapshotCascadeScenarios with CdfMode
