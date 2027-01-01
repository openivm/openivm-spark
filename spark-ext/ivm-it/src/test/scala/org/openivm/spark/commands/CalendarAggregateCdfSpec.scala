package org.openivm.spark.commands

import org.openivm.spark.common.{MvCatalog, RefreshProfileCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{LocalDate, ZoneId}

class CalendarAggregateCdfSpec extends IvmParitySpecBase("calendar-aggregate") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.profile.refresh"                           -> "true",
    "spark.sql.session.timeZone"                              -> "Pacific/Kiritimati",
    "spark.databricks.delta.merge.deletionVectors.persistent" -> "true"
  )

  it("proves an older DISTINCT baseline once and reuses its persisted proof after cold restarts") {
    val source = "calendar_proof_issues"
    val view   = "calendar_proof_distinct"
    val query  = s"SELECT DISTINCT arm_id,platform,issue,uploaded FROM $source"
    sql(s"CREATE TABLE $source (id INT,arm_id STRING,platform STRING,issue STRING,uploaded TIMESTAMP) USING DELTA")
    sql(s"""INSERT INTO $source VALUES
      |(1,'a','sql','warning',TIMESTAMP '2026-01-01'),
      |(2,'a','sql','warning',TIMESTAMP '2026-01-01'),
      |(3,NULL,'sql',NULL,TIMESTAMP '2026-01-02')""".stripMargin)
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    val name = spark.sessionState.sqlParser.parseTableIdentifier(view)
    def meta = MvCatalog.lookup(spark, name).get
    def proofs = RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(view) && r.stepName == "stored_rows_proof")
    def coldRestart(): Unit = {
      val catalog = spark.sharedState.externalCatalog
      val tables  = catalog.listDatabases().flatMap(db => catalog.listTables(db).map(catalog.getTable(db, _)))
      ExactTextCdf.forgetProofsForTesting()
      restartSpark(extraSparkConf)
      tables.foreach(spark.sessionState.catalog.createTable(_, ignoreIfExists = true, validateLocation = false))
    }
    def check(change: String): Unit = {
      sql(change)
      refreshMv(view)
      assertMvCorrect(view, query)
    }

    meta.properties.contains(ClockedCdf.Property) shouldBe true
    meta.properties.contains(ExactTextCdf.ClockedGroupRowsProperty) shouldBe false
    coldRestart()
    val before = proofs
    check(s"INSERT INTO $source VALUES (4,'b','mi','blocker',TIMESTAMP '2026-01-03')")
    proofs shouldBe before + 1
    meta.properties.contains(ExactTextCdf.ClockedGroupRowsProperty) shouldBe true
    coldRestart()
    check(s"DELETE FROM $source WHERE id=1")
    proofs shouldBe before + 1
    coldRestart()
    check(s"DELETE FROM $source WHERE id=2")
    proofs shouldBe before + 1
  }

  it("revisits only the changed groups of a date-filtered MAX and SUM, including null keys") {
    val source    = "calendar_meter_rows"
    val view      = "monthly_meters"
    val timestamp = "cast(current_date() AS TIMESTAMP)"
    val month     = "date_format(current_date(), 'yyyyMM')"
    val key       = "cast(date_format(date_trunc('month', t), 'yyyyMMdd') AS INT)"
    val query = s"""SELECT arm AS entity, $key AS day_key, meter,
      | max(date_trunc('SECOND', t)) AS latest, sum(amount) AS total
      |FROM $source
      |WHERE to_timestamp(ym, 'yyyyMM') BETWEEN current_date() - INTERVAL 180 DAYS AND current_date()
      | AND date_trunc('SECOND', t) >= current_date() - INTERVAL 180 DAYS
      |GROUP BY arm, $key, meter""".stripMargin
    sql(
      s"CREATE TABLE $source (id INT, arm STRING, meter STRING, t TIMESTAMP, ym STRING, amount DECIMAL(12,2)) USING DELTA"
    )
    sql(s"""INSERT INTO $source VALUES
      |(1,NULL,'a',$timestamp,$month,1),(2,NULL,'a',$timestamp,$month,1),
      |(3,'moving',NULL,$timestamp,$month,NULL),(4,'untouched','b',$timestamp,$month,12)""".stripMargin)
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    val initial = mvDataVersion(view)
    val meta    = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    meta.refreshType shouldBe RefreshTypeCode.GroupRecompute

    sql(s"UPDATE $source SET amount = 5, t = t + INTERVAL 1 SECOND WHERE id = 1")
    sql(s"UPDATE $source SET arm = 'other' WHERE id = 3")
    refreshMv(view)
    assertMvCorrect(view, query)

    sql(s"DELETE FROM $source WHERE id IN (1,3)")
    sql(s"INSERT INTO $source VALUES (5,'new',NULL,$timestamp,$month,NULL)")
    refreshMv(view)
    assertMvCorrect(view, query)
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", initial + 1)
      .load(mvDataLocation(view))
    changes.where("entity = 'untouched'").count() shouldBe 0L
    changes.where("entity IS NULL AND _change_type = 'insert'").count() shouldBe 2L

    val before = mvDataVersion(view)
    sql(s"INSERT INTO $source VALUES (6,'hidden','b',$timestamp,NULL,8)")
    refreshMv(view)
    mvDataVersion(view) shouldBe before
    assertMvCorrect(view, query)
    val steps = sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .filter(_.getAs[String]("view_name").endsWith(view))
      .map(_.getAs[String]("step_name"))
    steps.count(_ == "calendar_aggregate_groups") shouldBe 3
    steps should not contain "execute_full_refresh_writer"
  }

  it("adds and removes group members across a local day boundary without any Delta commits") {
    val source = "calendar_daily_meter_rows"
    val view   = "calendar_daily_meters"
    // Both NULL -> true and true -> NULL are membership changes under SQL filtering.
    val query =
      s"SELECT id, sum(amount) AS total FROM $source WHERE CASE WHEN d = current_date() THEN true END GROUP BY id"
    sql(s"CREATE TABLE $source (id INT, d DATE, amount DOUBLE) USING DELTA")
    sql(s"""INSERT INTO $source VALUES
      |(1,current_date(),4),(1,date_add(current_date(),1),7),
      |(2,current_date(),1),(NULL,date_add(current_date(),1),NULL)""".stripMargin)
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    val meta     = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    val zone     = ZoneId.of(spark.sessionState.conf.sessionLocalTimeZone)
    val tomorrow = LocalDate.now(zone).plusDays(1).atStartOfDay(zone).toInstant
    val plan =
      ClockedCdf.prepare(spark, query, spark.sql(query).queryExecution.analyzed, meta.sourceTables, tomorrow).get
    val action = plan.refresh(
      spark,
      meta,
      Map(meta.sourceTables.head -> spark.table(source).schema),
      Nil,
      Map.empty,
      insertOnly = false
    )
    val update = action.collect { case u: ClockedCdf.Update => u }.get
    CommandLocalState.withDmlBypass(update.write())
    spark.conf.get("spark.databricks.delta.merge.deletionVectors.persistent") shouldBe "true"
    assertMvCorrect(view, query.replace("current_date()", "date_add(current_date(),1)"))

    // The group repair refuses these shapes; only the exact clock-window recompute takes them.
    def reason(sqlText: String): Option[String] =
      ClockedCdf
        .prepare(spark, sqlText, spark.sql(sqlText).queryExecution.analyzed, meta.sourceTables)
        .map(_.plan.reason)
    reason(s"SELECT sum(amount) AS total FROM $source WHERE d = current_date() GROUP BY id") shouldBe
      Some(ClockWindow.Reason)
    reason(
      s"SELECT id, sum(amount) AS total FROM $source WHERE d = current_date() GROUP BY id HAVING sum(amount) > 1"
    ) shouldBe Some(ClockWindow.Reason)
    reason(
      s"SELECT id, max(current_timestamp()) AS latest FROM $source WHERE d = current_date() GROUP BY id"
    ) shouldBe Some(ClockWindow.Reason)
  }

  it("restores the user's deletion vector setting after a failed nullable-key merge") {
    val rows = spark.sql("SELECT cast(NULL AS INT) AS id, 1 AS total")
    intercept[org.apache.spark.sql.AnalysisException] {
      CommandLocalState.withDmlBypass {
        WindowActiveKeys.replaceKeys("missing_calendar_merge_target", rows.select("id"), rows)
      }
    }
    spark.conf.get("spark.databricks.delta.merge.deletionVectors.persistent") shouldBe "true"
  }

  for (dv <- Seq(false, true); carry <- Seq(false, true)) {
    it(s"preserves replacement and retained bags with repeated repair keys, DV=$dv and clock=$carry") {
      val target = s"calendar_repeat_keys_${dv}_$carry"
      sql(s"""CREATE TABLE $target (owner STRING, bucket INT, item INT, checked TIMESTAMP)
        |USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors'='$dv')""".stripMargin)
      sql(s"""INSERT INTO $target VALUES
        |(NULL,NULL,1,timestamp_micros(100)),('a',1,2,timestamp_micros(100)),
        |('partial',NULL,3,timestamp_micros(100)),('untouched',1,4,timestamp_micros(100)),
        |('untouched',1,4,timestamp_micros(100)),(NULL,9,5,timestamp_micros(100))""".stripMargin)
      val keys = sql("""SELECT * FROM VALUES
        |(CAST(NULL AS STRING),CAST(NULL AS INT)),(NULL,NULL),
        |('a',1),('a',1),('partial',NULL),('partial',NULL) AS keys(owner,bucket)""".stripMargin)
      val rows = sql("""SELECT owner,bucket,item,timestamp_micros(200) AS checked FROM VALUES
        |(CAST(NULL AS STRING),CAST(NULL AS INT),10),(NULL,NULL,10),
        |('a',1,20),('a',1,20),('partial',NULL,30) AS fresh(owner,bucket,item)""".stripMargin)
      CommandLocalState.withDmlBypass {
        WindowActiveKeys.replaceKeys(target, keys, rows, if (carry) Some("checked" -> 200L) else None)
      }
      val retainedClock = if (carry) 200 else 100
      assertMvCorrect(
        target,
        s"""SELECT owner,bucket,item,timestamp_micros(micros) AS checked FROM VALUES
           |(CAST(NULL AS STRING),CAST(NULL AS INT),10,200),(NULL,NULL,10,200),
           |('a',1,20,200),('a',1,20,200),('partial',NULL,30,200),
           |('untouched',1,4,$retainedClock),('untouched',1,4,$retainedClock),
           |(NULL,9,5,$retainedClock) AS expected(owner,bucket,item,micros)""".stripMargin
      )
      spark.conf.get("spark.databricks.delta.merge.deletionVectors.persistent") shouldBe "true"
    }
  }
}
