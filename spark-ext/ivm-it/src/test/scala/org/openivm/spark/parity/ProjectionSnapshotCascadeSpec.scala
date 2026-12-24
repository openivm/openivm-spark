package org.openivm.spark.parity

import org.openivm.spark.commands.CommandConcurrencyInjection
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  RefreshProfileCatalog,
  RefreshTypeCode,
  RetainedDeltaRows,
  StagingCatalog,
  StagingDelta
}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

abstract class ProjectionSnapshotCascadeScenarios extends IvmParitySpecBase("projection-snapshot-cascade") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                -> "true",
    FeatureGate.StreamingCheckpointArchiveUriKey -> new java.io.File(warehouseDir, "archive").toURI.toString
  )

  it("keeps children created before and after a CDF text append aligned with the parent") {
    val src    = "psc_bytes_src"
    val parent = "psc_bytes_parent"
    val early  = "psc_bytes_early"
    val late   = "psc_bytes_late"
    val copy   = "psc_bytes_copy"
    def create(view: String, body: String): Unit =
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body").collect()
    val matches = s"SELECT id FROM $parent WHERE s='\uFFFD'"
    val raw     = s"SELECT id FROM $parent WHERE hex(s)='80'"
    val rows    = s"SELECT id,s FROM $parent"
    sql(s"CREATE TABLE $src (id INT,s STRING) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    create(parent, s"SELECT id,s FROM $src WITH ('changeFeedMode'='cdf')")
    create(early, matches)
    assertMvCorrect(early, matches)
    sql(s"INSERT INTO $src VALUES (7,CAST(X'80' AS STRING)),(8,CAST(X'80' AS STRING))")
    refreshMv(parent)
    refreshMv(early)
    assertMvCorrect(early, matches)
    create(late, raw)
    create(copy, rows)
    assertMvCorrect(late, raw)
    assertMvCorrect(copy, rows)

    sql(s"DELETE FROM $src WHERE id=7")
    sql(s"UPDATE $src SET s=NULL WHERE id=8")
    refreshMv(parent)
    Seq(early -> matches, late -> raw, copy -> rows).foreach { case (child, body) =>
      refreshMv(child)
      assertMvCorrect(child, body)
    }
  }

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

  Seq("LEFT", "INNER").foreach { join =>
    it(s"filters both $join lookup images before evaluating an ANSI cast") {
      val ansi     = "spark.sql.ansi.enabled"
      val previous = spark.conf.get(ansi)
      val prefix   = s"psc_${join.toLowerCase(java.util.Locale.ROOT)}"
      val view     = s"${prefix}_items"
      val tags     = s"${prefix}_tags"
      try {
        spark.conf.set(ansi, "true")
        sql(s"CREATE TABLE ${prefix}_buckets (code INT) USING DELTA")
        sql(s"CREATE TABLE ${prefix}_links (item INT, ref INT, active BOOLEAN) USING DELTA")
        sql(s"CREATE TABLE $tags (ref INT, tag STRING) USING DELTA")
        sql(s"INSERT INTO ${prefix}_buckets VALUES (NULL),(7)")
        sql(s"INSERT INTO ${prefix}_links VALUES (1,10,false)")
        if (join == "INNER") sql(s"INSERT INTO $tags VALUES (10,NULL)")
        val body = s"""SELECT b.code,r.item FROM ${prefix}_buckets b LEFT JOIN (
                     |  SELECT l.item, CAST(t.tag AS INT) AS code
                     |  FROM ${prefix}_links l $join JOIN $tags t ON l.ref=t.ref
                     |  WHERE l.active OR t.tag IS NULL
                     |) r ON b.code <=> r.code""".stripMargin
        sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body")
        def check(change: String): Unit = {
          sql(change)
          refreshMv(view)
          assertMvCorrect(view, body)
        }
        if (join == "LEFT") {
          check(s"INSERT INTO $tags VALUES (10,'bad')")
          check(s"DELETE FROM $tags WHERE ref=10")
        } else {
          check(s"UPDATE $tags SET tag='bad' WHERE ref=10")
          check(s"UPDATE $tags SET tag=NULL WHERE ref=10")
        }
        val before = mvDataVersion(view)
        sql(s"INSERT INTO ${prefix}_links VALUES (2,20,true)")
        sql(s"INSERT INTO $tags VALUES (20,'bad')")
        intercept[Exception](refreshMv(view)).getMessage should include("CAST_INVALID_INPUT")
        mvDataVersion(view) shouldBe before
      } finally spark.conf.set(ansi, previous)
    }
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

class ProjectionSnapshotCascadeSpec extends ProjectionSnapshotCascadeScenarios with InterceptMode {
  private val strict = "REFRESH POLICY INCREMENTAL STRICT"

  private def signedStage(child: String) = {
    val meta   = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(child)).get
    val stages = StagingCatalog.collectFor(spark, child, meta.sourceTables, meta.sourceWatermarks)
    stages.map(_.opType) shouldBe Seq(StagingDelta.OpTypes.MvViewDelta)
    spark.read.format("delta").load(stages.head.stagingPath)
  }

  Seq(false, true).foreach { pinned =>
    it(s"preserves both signs of floating zero across first and last matches (pinned: $pinned)") {
      val base   = s"psc_zero_${pinned}_fact"
      val labels = s"psc_zero_${pinned}_labels"
      val view   = s"psc_zero_${pinned}_view"
      val copy   = s"psc_zero_${pinned}_copy"
      sql(s"CREATE TABLE $base (id INT, rev INT) USING DELTA")
      sql(s"CREATE TABLE $labels (id INT, rev INT, tag STRING) USING DELTA")
      sql(s"INSERT INTO $base VALUES (1,1),(1,1),(2,1)")
      sql(s"INSERT INTO $labels VALUES (2,2,'2.5')")
      val source = if (pinned) s"$base VERSION AS OF ${DeltaTableVersion.requireLatest(spark, base)}" else base
      val body = s"""SELECT f.id, CAST(COALESCE(d.tag,'0.0') AS DOUBLE) AS amount,
                    |       CAST(COALESCE(d.tag,'0.0') AS FLOAT) AS weight
                    |FROM $source f LEFT JOIN $labels d ON f.id=d.id AND f.rev<d.rev""".stripMargin
      val visible = "id, CAST(amount AS STRING) AS amt, CAST(weight AS STRING) AS wt"
      sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
      sql(s"CREATE MATERIALIZED VIEW $copy $strict AS SELECT $visible FROM $view")

      def check(removed: String, added: String): Unit = {
        refreshMv(view)
        val stage = signedStage(copy)
        stage.columns.toSeq shouldBe Seq("id", "amount", "weight", "openivm_multiplicity")
        val signs = stage.selectExpr("id", "CAST(amount AS STRING)", "CAST(weight AS STRING)", "openivm_multiplicity")
        val expected = sql(
          s"SELECT * FROM VALUES (1,'$removed','$removed',-1),(1,'$removed','$removed',-1)," +
            s"(1,'$added','$added',1),(1,'$added','$added',1)"
        )
        signs.exceptAll(expected).count() shouldBe 0L
        expected.exceptAll(signs).count() shouldBe 0L
        refreshMv(copy)
        assertMvCorrect(view, body)
        assertMvCorrect(copy, s"SELECT $visible FROM ($body) p")
      }

      sql(s"INSERT INTO $labels VALUES (1,2,'-0.0')")
      check("0.0", "-0.0")
      sql(s"DELETE FROM $labels WHERE id=1")
      check("-0.0", "0.0")
    }

    it(s"repairs an old bucket even when a joined lookup moves outside every current bucket (pinned: $pinned)") {
      val buckets = s"psc_${pinned}_buckets"
      val links   = s"psc_${pinned}_links"
      val tags    = s"psc_${pinned}_tags"
      val view    = s"psc_${pinned}_items"
      val copy    = s"psc_${pinned}_items_copy"
      sql(s"CREATE TABLE $buckets (code STRING) USING DELTA")
      sql(s"CREATE TABLE $links (item INT, ref INT, active BOOLEAN) USING DELTA")
      sql(s"CREATE TABLE $tags (ref INT, tag STRING, extra MAP<STRING,INT>) USING DELTA")
      sql(s"INSERT INTO $buckets VALUES (NULL),(NULL),('next'),('stable')")
      val source = if (pinned) s"$buckets VERSION AS OF ${DeltaTableVersion.requireLatest(spark, buckets)}" else buckets
      if (pinned) sql(s"INSERT INTO $buckets VALUES ('outside'),('next')")
      sql(s"INSERT INTO $links VALUES (1,10,true),(2,20,true),(3,30,true),(4,10,false)")
      sql(s"INSERT INTO $tags VALUES (20,'next',NULL),(30,'stable',NULL)")
      val body = s"""SELECT b.code, r.item FROM $source b LEFT JOIN (
                    |  SELECT l.item, t.tag FROM $links l LEFT JOIN $tags t ON l.ref=t.ref
                    |  WHERE l.active OR t.tag IS NULL
                    |) r ON b.code <=> r.tag""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")

      def splitInsert(first: String, late: String): Unit = {
        val before = mvDataVersion(view)
        sql(first)
        val failure = intercept[RuntimeException] {
          CommandConcurrencyInjection.withAfterRefreshCollect(sql(late).collect())(refreshMv(view))
        }
        failure.getMessage should include("Staged lookup cut changed after collection")
        mvDataVersion(view) shouldBe before
      }

      def insertTag(tag: String): String = s"INSERT INTO $tags VALUES (10,'$tag',map('unused',1))"
      splitInsert(insertTag("outside"), insertTag("outside"))
      refreshMv(view)
      assertMvCorrect(view, body)
      sql(s"CREATE MATERIALIZED VIEW $copy $strict AS SELECT code,item FROM $view")
      sql(s"DELETE FROM $tags WHERE ref=10")
      refreshMv(view)
      refreshMv(copy)
      assertMvCorrect(view, body)
      assertMvCorrect(copy, body)

      if (!pinned) {
        splitInsert(s"INSERT INTO $buckets VALUES ('mid')", insertTag("mid"))
        sql(s"DELETE FROM $tags WHERE ref=10")
        refreshMv(view)
        refreshMv(copy)
        assertMvCorrect(view, body)
        assertMvCorrect(copy, body)
      }

      splitInsert(insertTag("next"), insertTag("next"))
      refreshMv(view)
      val stage = signedStage(copy)
      stage.columns.toSeq shouldBe Seq("code", "item", "openivm_multiplicity")
      stage.where("code='stable'").count() shouldBe 0L
      stage.where("openivm_multiplicity=-1").count() shouldBe 4L
      stage.where("openivm_multiplicity=1").count() shouldBe 4L
      refreshMv(copy)
      assertMvCorrect(view, body)
      assertMvCorrect(copy, body)
    }
  }

  it("rejects a joined lookup deletion under a different time zone before consuming it") {
    val zone     = "spark.sql.session.timeZone"
    val previous = spark.conf.get(zone)
    try {
      spark.conf.set(zone, "UTC")
      sql("CREATE TABLE psc_days (day DATE) USING DELTA")
      sql("CREATE TABLE psc_day_links (item INT, ref INT) USING DELTA")
      sql("CREATE TABLE psc_times (ref INT, stamp TIMESTAMP) USING DELTA")
      sql("INSERT INTO psc_days VALUES (NULL),(DATE '2026-01-03')")
      sql("INSERT INTO psc_day_links VALUES (1,10)")
      sql("INSERT INTO psc_times VALUES (10,TIMESTAMP '2026-01-03 00:30:00Z')")
      val body = """SELECT b.day,r.item FROM psc_days b LEFT JOIN (
                   |  SELECT l.item,CAST(t.stamp AS DATE) AS tag
                   |  FROM psc_day_links l LEFT JOIN psc_times t ON l.ref=t.ref
                   |) r ON b.day <=> r.tag""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW psc_day_items $strict AS $body")
      val before = mvDataVersion("psc_day_items")
      sql("DELETE FROM psc_times WHERE ref=10")
      spark.conf.set(zone, "America/Los_Angeles")
      intercept[RuntimeException](refreshMv("psc_day_items")).getMessage should include("Restore the baseline")
      mvDataVersion("psc_day_items") shouldBe before
      spark.conf.set(zone, "UTC")
      refreshMv("psc_day_items")
      assertMvCorrect("psc_day_items", body)
    } finally spark.conf.set(zone, previous)
  }

  it("cascades a live lookup's first and last matches across consecutive pinned refreshes") {
    sql("CREATE TABLE psc_pin_fact (id INT, code INT) USING DELTA")
    sql("CREATE TABLE psc_pin_labels (code INT, tag STRING) USING DELTA")
    sql("INSERT INTO psc_pin_fact VALUES (1,10),(1,10),(2,20)")
    val pin = DeltaTableVersion.requireLatest(spark, "psc_pin_fact")
    sql("INSERT INTO psc_pin_fact VALUES (3,10)")
    sql("INSERT INTO psc_pin_labels VALUES (20,'stable')")
    val body = s"""SELECT f.id, d.tag FROM psc_pin_fact VERSION AS OF $pin f
                  |LEFT JOIN psc_pin_labels d ON f.code=d.code""".stripMargin
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE MATERIALIZED VIEW psc_pin_parent $policy AS $body")
    sql(s"CREATE MATERIALIZED VIEW psc_pin_copy $policy AS SELECT id, tag FROM psc_pin_parent")

    def check(): Unit = {
      refreshMv("psc_pin_parent")
      refreshMv("psc_pin_copy")
      assertMvCorrect("psc_pin_parent", body)
      assertMvCorrect("psc_pin_copy", body)
    }

    sql("INSERT INTO psc_pin_labels VALUES (10,'late')")
    check()
    sql("DELETE FROM psc_pin_labels WHERE code=10")
    check()
  }
}

class ProjectionSnapshotCascadeCdfSpec extends ProjectionSnapshotCascadeScenarios with CdfMode {
  it("combines a public layout transition on either side with a live lookup change") {
    sql("CREATE TABLE psc_roots (id INT) USING DELTA")
    sql("CREATE TABLE psc_refs (id INT) USING DELTA")
    sql("CREATE TABLE psc_names (id INT, name STRING) USING DELTA")
    sql("INSERT INTO psc_roots VALUES (1),(1),(2),(4)")
    sql("INSERT INTO psc_refs VALUES (1),(2),(3)")
    sql("CREATE MATERIALIZED VIEW psc_items REFRESH POLICY FULL AS SELECT id FROM psc_roots")
    val lookup = "SELECT r.id,n.name FROM psc_refs r LEFT JOIN psc_names n ON r.id=n.id"
    sql(s"CREATE MATERIALIZED VIEW psc_lookup REFRESH POLICY FULL AS $lookup")
    val body = "SELECT i.id,l.name FROM psc_items i LEFT JOIN psc_lookup l ON i.id=l.id"
    val view = "psc_combined"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body")
    sql("INSERT INTO psc_names VALUES (1,'first')")
    sql("ALTER MATERIALIZED VIEW psc_lookup SET REFRESH POLICY INCREMENTAL")
    refreshMv(view)
    assertMvCorrect(view, body)

    sql("UPDATE psc_roots SET id=3 WHERE id=4")
    sql("ALTER MATERIALIZED VIEW psc_items SET REFRESH POLICY INCREMENTAL")
    sql("INSERT INTO psc_names VALUES (2,'second'),(3,'new')")
    refreshMv("psc_lookup")
    refreshMv(view)
    assertMvCorrect(view, body)
    val version = mvDataVersion(view)
    refreshMv(view)
    mvDataVersion(view) shouldBe version
  }

  it("maintains the unlimited backing rows under a Top-K outer lookup on plain REFRESH") {
    sql("CREATE TABLE psc_orders (id INT) USING DELTA")
    sql("CREATE TABLE psc_tags (id INT, tag STRING) USING DELTA")
    sql("INSERT INTO psc_orders VALUES (1),(2)")
    val rows = "SELECT i.id AS item_id,t.tag FROM psc_orders i LEFT JOIN psc_tags t ON i.id=t.id"
    val top  = s"$rows ORDER BY item_id, tag LIMIT 1"
    sql(s"CREATE MATERIALIZED VIEW psc_first REFRESH POLICY INCREMENTAL STRICT AS $top")
    sql("INSERT INTO psc_tags VALUES (1,'first'),(2,'hidden')")
    refreshMv("psc_first")
    assertMvCorrect("psc_first", top)
    assertMvCorrect("psc_first__ivm_data", rows)
  }
}
