package org.openivm.spark.commands

import org.openivm.spark.common.{CdfChangeBatch, FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** The refreshes that compare all stored rows of a view with its definition, when each night starts a new driver
  * (#813). A refresh that proved them records it, so later drivers compare them again only after the rows, the inputs'
  * accepted versions, the definition, the settings or the build differ.
  */
class StoredRowsProofRepeatCdfSpec extends IvmParitySpecBase("stored-rows-proof-repeat") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"                                      -> "UTC",
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed" -> "true",
    FeatureGate.ProfileRefreshKey                                     -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                              -> "false"
  )

  private def meta(view: String) =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  // A reused or skipped proof leaves a step too, without the work.
  private def proofs(view: String): Int =
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r =>
        r.viewName.endsWith(view) && r.stepName == "stored_rows_proof" &&
          !r.detail.contains("outcome=reused") && !r.detail.contains("outcome=skipped")
      )

  private case class Case(view: String, query: String, night: Int => Unit)

  /** Each span of `<p>_spans` counts the matching rows of `<p>_hits`. */
  private def spans(p: String, hits: Boolean = true, options: String = ""): (String, String) = {
    sql(s"CREATE TABLE ${p}_spans(k STRING, d DATE) USING DELTA")
    sql(s"CREATE TABLE ${p}_hits(k STRING, d DATE) USING DELTA")
    sql(s"INSERT INTO ${p}_spans VALUES ('a',DATE'2026-01-03'),('a',DATE'2026-01-05'),('b',DATE'2026-01-04')")
    if (hits) sql(s"INSERT INTO ${p}_hits VALUES ('a',DATE'2026-01-03'),('a',DATE'2026-01-03')")
    def query(read: String) =
      s"""WITH spans AS (SELECT k, d AS hi, date_sub(d,2) AS lo FROM ${p}_spans $read),
         | counts AS (SELECT s.k, s.hi, count(h.d) AS n FROM spans s
         | LEFT JOIN ${p}_hits h ON s.k=h.k AND s.hi>=h.d AND s.lo<=h.d GROUP BY s.k,s.hi)
         | SELECT k, hi, n FROM counts""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW ${p}_mv REFRESH POLICY INCREMENTAL STRICT AS ${query(options)}")
    s"${p}_mv" -> query("")
  }

  private def addSpan(p: String, night: Int): Unit = {
    sql(s"INSERT INTO ${p}_spans VALUES ('c',date_add(DATE'2026-02-01',$night))")
    ()
  }

  private def projection(table: String, options: String): (String, String) = {
    sql(s"CREATE TABLE $table USING DELTA AS SELECT 1 AS id, 'a' AS name")
    val query = s"SELECT id, upper(name) AS name FROM $table"
    sql(s"CREATE MATERIALIZED VIEW ${table}_mv REFRESH POLICY INCREMENTAL STRICT AS $query $options")
    s"${table}_mv" -> query
  }

  private val subscribed = "WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"

  private val cases = Seq[(String, () => Case)](
    "an input has no rows" -> { () =>
      val (view, query) = spans("srn_empty", hits = false)
      Case(view, query, addSpan("srn_empty", _))
    },
    "an input is replaced as a whole" -> { () =>
      val (view, query) = spans("srn_repl")
      Case(
        view,
        query,
        n =>
          sql(
            "CREATE OR REPLACE TABLE srn_repl_hits USING DELTA AS SELECT 'a' AS k, DATE'2026-01-03' AS d UNION ALL " +
              s"SELECT 'b', date_add(DATE'2026-01-02',${n % 3})"
          )
      )
    },
    "the input of a STRING projection is replaced as a whole" -> { () =>
      val (view, query) = projection("srn_text", "")
      Case(
        view,
        query,
        n =>
          sql(s"CREATE OR REPLACE TABLE srn_text USING DELTA AS SELECT 1 AS id, 'a' AS name UNION ALL SELECT $n, 'n$n'")
      )
    },
    "a window view without an aggregate reads STRING columns" -> { () =>
      sql("CREATE TABLE srn_items(item INT, area STRING, member INT) USING DELTA")
      sql("CREATE TABLE srn_people(member INT, label STRING, rev INT) USING DELTA")
      sql("INSERT INTO srn_items VALUES (1,'a',1),(2,'a',2),(3,NULL,3)")
      sql("INSERT INTO srn_people VALUES (1,'A',1),(1,'B',2),(2,'C',1)")
      def query(clock: String) = s"""WITH ranked AS (
        | SELECT *, row_number() OVER (PARTITION BY area ORDER BY item, member) AS pos FROM srn_items
        |), names AS (
        | SELECT *, row_number() OVER (PARTITION BY member ORDER BY rev DESC, label) AS newest FROM srn_people
        |) SELECT i.area AS location, i.pos, i.item, p.label$clock
        |FROM ranked i LEFT JOIN names p ON i.member = p.member AND p.newest=1""".stripMargin
      sql(
        "CREATE MATERIALIZED VIEW srn_hops_mv REFRESH POLICY INCREMENTAL STRICT AS " +
          query(", current_timestamp() AS checked")
      )
      Case(
        "srn_hops_mv",
        query(", current_timestamp() AS checked"),
        n => sql(s"INSERT INTO srn_items VALUES (${10 + n},'a',2)")
      )
    },
    "an input is subscribed" -> { () =>
      val (view, query) = spans("srn_sub", options = subscribed)
      Case(view, query, addSpan("srn_sub", _))
    },
    "the input of a STRING projection is subscribed" -> { () =>
      val (view, query) = projection("srn_subtext", subscribed)
      Case(view, query, n => sql(s"INSERT INTO srn_subtext VALUES (${10 + n},'n$n')"))
    },
    "the inputs are only optimized on some nights" -> { () =>
      val (view, query) = spans("srn_quiet")
      Case(
        view,
        query,
        n => {
          Seq("spans", "hits").foreach(t => sql(s"OPTIMIZE srn_quiet_$t").collect())
          refreshMv(view)
          ExactTextCdf.forgetProofsForTesting()
          addSpan("srn_quiet", n)
        }
      )
    },
    "an input is reloaded with the same rows" -> { () =>
      val (view, query) = spans("srn_zero")
      Case(
        view,
        query,
        n => {
          sql("DELETE FROM srn_zero_hits")
          sql("INSERT INTO srn_zero_hits VALUES ('a',DATE'2026-01-03'),('a',DATE'2026-01-03')")
          refreshMv(view)
          addSpan("srn_zero", n)
        }
      )
    }
  )

  cases.foreach { case (name, build) =>
    it(s"keeps the proof over nights when $name, and still finds a changed row") {
      val Case(view, query, night) = build()
      def refreshed(n: Int): Int = {
        ExactTextCdf.forgetProofsForTesting()
        night(n)
        val before = proofs(view)
        refreshMv(view)
        val expected = ClockedCdf.recordedInstant(meta(view)).fold(query) { clock =>
          query.replace("current_timestamp()", s"TIMESTAMP '$clock'")
        }
        assertMvCorrect(view, expected)
        proofs(view) - before
      }
      // The first nights may prove what CREATE or a skipped check left unproven.
      (1 to 2).foreach(refreshed)
      (3 to 5).map(refreshed) shouldBe Seq(0, 0, 0)

      val column = spark.table(view).schema.fields.find(_.dataType.typeName == "string").get.name
      CommandLocalState.withDmlBypass {
        sql(s"UPDATE delta.`${meta(view).location}` SET `$column` = 'wrong' WHERE `$column` IS NOT NULL").collect()
      }
      acknowledgeTarget(view)
      ExactTextCdf.forgetProofsForTesting()
      night(6)
      val version = mvDataVersion(view)
      intercept[Exception](refreshMv(view)).getMessage should include regex "the rows it stores|baseline is incomplete"
      mvDataVersion(view) shouldBe version
    }
  }

  it("does not certify an unproven quiet cut before a real grouped change") {
    val (view, query) = spans("srn_unearned")
    val created = meta(view)
    val current = created.copy(properties =
      created.properties - ExactTextCdf.ClockedGroupRowsProperty - ExactTextCdf.ProvenProperty
    )
    MvCatalog.upsert(spark, current)
    ExactTextCdf.forgetProofsForTesting()
    val source = current.sourceTables.find(_.endsWith("srn_unearned_spans")).get
    val log = DeltaTableVersion.deltaLogOption(spark, source).get
    val start = log.update().version
    sql(s"ALTER TABLE $source SET TBLPROPERTIES ('quiet_cut_fixture'='1')")
    val program =
      ClockedCdf.prepare(spark, current.querySql, sql(query).queryExecution.analyzed, current.sourceTables,
        registered = Some(current)).get
    program.proveGroups shouldBe true
    program.proofQuery shouldBe None
    val update = program
      .refresh(
        spark,
        current,
        current.sourceTables.map(name => name -> spark.table(name).schema).toMap,
        Seq(CdfChangeBatch(source, start, log.update().version)),
        Map.empty,
        insertOnly = false
      )
      .collect { case value: ClockedCdf.Update => value }
      .get
    update.textWindow shouldBe None
    assertMvCorrect(view, query)
    addSpan("srn_unearned", 1)
    val before = proofs(view)
    refreshMv(view)
    proofs(view) - before shouldBe 1
    assertMvCorrect(view, query)
  }

  it("keeps a grouped proof across target maintenance but not a foreign write followed by maintenance") {
    val (view, query) = spans("srn_maint")
    (1 to 2).foreach { n =>
      addSpan("srn_maint", n)
      refreshMv(view)
    }
    val target = s"delta.`${meta(view).location}`"
    val proven = mvDataVersion(view)
    sql(s"OPTIMIZE $target").collect()
    sql(s"VACUUM $target RETAIN 168 HOURS").collect()
    mvDataVersion(view) should be > proven
    ExactTextCdf.forgetProofsForTesting()
    addSpan("srn_maint", 3)
    val before = proofs(view)
    refreshMv(view)
    proofs(view) - before shouldBe 0
    assertMvCorrect(view, query)

    CommandLocalState.withDmlBypass {
      sql(s"UPDATE $target SET n = n + 1 WHERE k = 'a'").collect()
      val changed = mvDataVersion(view)
      sql(s"OPTIMIZE $target").collect()
      mvDataVersion(view) should be > changed
    }
    acknowledgeTarget(view)
    ExactTextCdf.forgetProofsForTesting()
    addSpan("srn_maint", 4)
    val version = mvDataVersion(view)
    intercept[Exception](refreshMv(view)).getMessage should include regex "the rows it stores|baseline is incomplete"
    mvDataVersion(view) shouldBe version
  }

  it("rechecks a grouped proof after RESTORE and an engine change") {
    val (view, query) = spans("srn_invalid")
    addSpan("srn_invalid", 1)
    refreshMv(view)
    val original = mvDataVersion(view)
    CommandLocalState.withDmlBypass {
      sql(s"UPDATE delta.`${meta(view).location}` SET n = n + 1").collect()
      sql(s"RESTORE TABLE delta.`${meta(view).location}` TO VERSION AS OF $original").collect()
    }
    acknowledgeTarget(view)
    def rechecked(n: Int): Unit = {
      ExactTextCdf.forgetProofsForTesting()
      addSpan("srn_invalid", n)
      val before = proofs(view)
      refreshMv(view)
      proofs(view) - before shouldBe 1
      assertMvCorrect(view, query)
    }
    rechecked(2)
    spark.conf.set(MaintenanceBuild.TestBuildKey, "stored-rows-new-build")
    try rechecked(3)
    finally spark.conf.unset(MaintenanceBuild.TestBuildKey)
  }

  it("saves no proof of rows whose empty text partition key Delta stores as NULL") {
    val query = spans("srn_part")._2
    sql("DROP MATERIALIZED VIEW srn_part_mv")
    sql(s"CREATE MATERIALIZED VIEW srn_part_mv PARTITIONED BY (k) REFRESH POLICY INCREMENTAL STRICT AS $query")
    def saved: Boolean =
      meta("srn_part_mv").properties
        .get(ExactTextCdf.ClockedGroupRowsProperty)
        .exists(_.contains(s"@${mvDataVersion("srn_part_mv")}:"))
    addSpan("srn_part", 1)
    refreshMv("srn_part_mv")
    saved shouldBe true
    sql("INSERT INTO srn_part_spans VALUES ('',DATE'2026-03-01')")
    refreshMv("srn_part_mv")
    spark.table("srn_part_mv").where("k IS NULL").count() shouldBe 1L
    saved shouldBe false
  }
}
