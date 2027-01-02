package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{MvCatalog, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** IVM-DS's wide LEFT JOIN star views: every source changes in every batch, so
  * the compiled program has one delta term per source, each joined to all the
  * others. When planning that program costs more than the view's initial load,
  * the refresh recomputes the view and writes only the rows that differ.
  */
class RecomputeDiffCdfSpec extends IvmParitySpecBase("recompute-diff") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map("spark.openivm.profile.refresh" -> "true")

  private def query(p: String, suffix: String): String =
    s"""SELECT e.event_day, e.units, COALESCE(a.offer, 'Unknown') AS offer,
       |  COALESCE(t.tier_key, 1) AS tier_key, COALESCE(h.household_key, -1) AS household_key, h.weight
       |FROM ${p}_events$suffix e
       |INNER JOIN ${p}_registry$suffix r ON e.registry_key = r.registry_key
       |LEFT JOIN ${p}_accounts$suffix a ON r.account_id = a.account_id
       |LEFT JOIN ${p}_tiers$suffix t ON COALESCE(a.tier, 'none') = t.tier
       |LEFT JOIN ${p}_households$suffix h ON COALESCE(a.household_id, -2) = h.household_id""".stripMargin

  private val sources = Seq(
    "events"     -> "event_day INT, registry_key BIGINT, units DOUBLE",
    "registry"   -> "registry_key BIGINT, account_id BIGINT",
    "accounts"   -> "account_id BIGINT, offer STRING, tier STRING, household_id BIGINT",
    "tiers"      -> "tier STRING, tier_key BIGINT",
    "households" -> "household_id BIGINT, household_key BIGINT, weight DOUBLE"
  )

  private def id(name: String) = TableIdentifier(name, Some("default"))

  private def setLoadMs(view: String, ms: Long): Unit = {
    val stored = MvCatalog.lookup(spark, id(view)).getOrElse(fail(s"Missing MV $view"))
    stored.properties.get(RecomputeDiff.LoadMsProperty).map(_.toLong).getOrElse(-1L) should be >= 0L
    MvCatalog.upsert(spark, stored.copy(properties = stored.properties + (RecomputeDiff.LoadMsProperty -> ms.toString)))
  }

  private def steps(view: String): Seq[String] =
    sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .toSeq
      .filter(_.getAs[String]("view_name").endsWith(view))
      .map(_.getAs[String]("step_name"))

  private def setProperties(view: String, values: (String, String)*): Unit = {
    val stored = MvCatalog.lookup(spark, id(view)).get
    MvCatalog.upsert(spark, stored.copy(properties = stored.properties ++ values))
  }

  private def setUp(p: String, view: String): Unit = {
    seed(p)
    sources.foreach { case (name, _) => sql(s"CREATE MATERIALIZED VIEW ${p}_$name AS SELECT * FROM ${p}_${name}_raw") }
    sql(s"CREATE MATERIALIZED VIEW $view AS ${query(p, "")}")
  }

  private def seed(p: String): Unit = {
    sources.foreach { case (name, schema) => sql(s"CREATE TABLE ${p}_${name}_raw($schema) USING DELTA") }
    sql(s"INSERT INTO ${p}_events_raw SELECT id % 7, id % 12, CAST(id % 3 AS DOUBLE) FROM range(60)")
    sql(s"INSERT INTO ${p}_events_raw SELECT 1, 3, 2D FROM range(3)")
    sql(s"INSERT INTO ${p}_registry_raw SELECT id, id % 5 FROM range(10)")
    sql(
      s"INSERT INTO ${p}_accounts_raw SELECT id, concat('o', id % 2), CASE WHEN id = 1 THEN NULL ELSE concat('t', id % 3) END, " +
        "CASE WHEN id = 2 THEN NULL ELSE id % 4 END FROM range(4)"
    )
    sql(s"INSERT INTO ${p}_tiers_raw VALUES ('t0', 10), ('t1', 11), ('none', 9)")
    sql(s"INSERT INTO ${p}_households_raw VALUES (0, 100, 0.5D), (1, 101, 0.0D), (3, 103, NULL), (-2, 99, 1.5D)")
  }

  private def change(p: String): Unit = {
    sql(s"INSERT INTO ${p}_events_raw SELECT id % 7, id % 14, CAST(id % 4 AS DOUBLE) FROM range(60, 75)")
    sql(s"DELETE FROM ${p}_events_raw WHERE registry_key = 3 AND units = 2D AND event_day = 1")
    sql(s"INSERT INTO ${p}_registry_raw VALUES (10, 4), (11, 6), (12, 1)")
    sql(s"UPDATE ${p}_accounts_raw SET tier = 't2' WHERE account_id = 0")
    sql(s"INSERT INTO ${p}_accounts_raw VALUES (4, 'o4', 't1', 3), (6, NULL, NULL, NULL)")
    sql(s"INSERT INTO ${p}_tiers_raw VALUES ('t2', 12)")
    sql(s"DELETE FROM ${p}_tiers_raw WHERE tier = 'none'")
    sql(s"UPDATE ${p}_households_raw SET weight = -0.0D WHERE household_id = 1")
    sql(s"INSERT INTO ${p}_households_raw VALUES (2, 102, 2.5D)")
    sources.foreach { case (name, _) => refreshMv(s"${p}_$name") }
  }

  Seq("shrink", "append", "mixed").foreach { mode =>
    it(s"does not replay a $mode diff in another SUM order after losing the staged blocks") {
      val path     = new java.io.File(warehouseDir, s"diff_loss_$mode").getAbsolutePath
      val previous = if (mode == "append") "SELECT 'A' k,0D v" else "SELECT * FROM VALUES ('A',0D),('B',2D) t(k,v)"
      val expected = if (mode == "shrink") "SELECT 'A' k,0D v" else "SELECT * FROM VALUES ('A',0D),('C',3D) t(k,v)"
      def result(query: String) =
        if (mode == "mixed") sql(query).selectExpr("k", "v > 0 AS v") else sql(query)
      val prior = result(previous)
      prior.write.format("delta").save(path)
      val log     = org.apache.spark.sql.delta.DeltaLog.forTable(spark, path)
      val version = log.update().version
      val sc      = spark.sparkContext
      val key     = "openivm.test.replayDiff"
      val before  = sc.getPersistentRDDs.keySet
      // Model the final reducer: the same three values arrive in a different order on replay.
      val rows = sc.parallelize(Seq(mode), 1).flatMap { branch =>
        val replay = org.apache.spark.TaskContext.get().getLocalProperty(key) == "true"
        val values = if (replay) Seq(1e16, -1e16, 1d) else Seq(1e16, 1d, -1e16)
        val sum    = values.foldLeft(0d)(_ + _)
        def row(k: String, v: Double, fresh: Long, old: Long) =
          org.apache.spark.sql.Row(k, v, fresh, old)
        (if (sum == 0d) Nil else List(row("A", 0d, 0L, 1L), row("A", sum, 1L, 0L))) ++
          (if (branch == "append") Nil else List(row("B", 2d, 0L, 1L))) ++
          (if (branch == "shrink") Nil else List(row("C", 3d, 1L, 0L)))
      }
      // A mixed view derives its BOOLEAN from the sum, as a query over a floating-point sum does.
      val shape = RecomputeDiff.changes(prior, prior, prior.schema).schema
      val sums = spark.createDataFrame(
        rows,
        org.apache.spark.sql.types.StructType(shape.map { f =>
          if (f.name == "v") f.copy(dataType = org.apache.spark.sql.types.DoubleType) else f
        })
      )
      val diff = if (mode == "mixed") sums.withColumn("v", sums("v") > 0) else sums
      var lost = false
      val timed = new RecomputeDiff.Timed {
        def apply[A](step: String)(body: => A): A = {
          val value = body
          if (step == RecomputeDiff.ChangedRowsStep) {
            sc.setLocalProperty(key, "true")
            val staged = sc.getPersistentRDDs.filterNot { case (id, _) => before(id) }
            staged.nonEmpty shouldBe true
            staged.values.foreach(_.unpersist(blocking = true))
            lost = true
          }
          value
        }
      }
      val attempt =
        try {
          scala.util.Try {
            WindowRankOne.withStagedChanges(diff) { changed =>
              RecomputeDiff.write(
                spark,
                path,
                changed,
                prior.schema,
                timed = timed,
                targetScope = Some("v.k IS NOT NULL")
              )
            }
          }
        } finally sc.setLocalProperty(key, null)
      lost shouldBe true
      val wanted = attempt.failed.toOption match {
        case Some(error) =>
          log.update().version shouldBe version
          withClue(error) {
            Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).exists { cause =>
              val message = String.valueOf(cause.getMessage).toLowerCase(java.util.Locale.ROOT)
              message.contains("checkpoint") && message.contains("block")
            } shouldBe true
          }
          prior
        case None =>
          log.update().version shouldBe version + 1L
          result(expected)
      }
      val actual = spark.read.format("delta").load(path)
      actual.exceptAll(wanted).count() shouldBe 0L
      wanted.exceptAll(actual).count() shouldBe 0L
    }
  }

  it("computes the staged rows of a diff without floating-point sums again after losing their blocks") {
    val path    = new java.io.File(warehouseDir, "diff_loss_exact").getAbsolutePath
    val prior   = sql("SELECT * FROM VALUES ('A', 0L), ('B', 2L) t(k, v)")
    val current = sql("SELECT * FROM VALUES ('A', 0L), ('C', 3L) t(k, v)")
    prior.write.format("delta").save(path)
    val log     = org.apache.spark.sql.delta.DeltaLog.forTable(spark, path)
    val version = log.update().version
    val sc      = spark.sparkContext
    val before  = sc.getPersistentRDDs.keySet
    var lost    = false
    val timed = new RecomputeDiff.Timed {
      def apply[A](step: String)(body: => A): A = {
        val value = body
        if (step == RecomputeDiff.ChangedRowsStep) {
          val staged = sc.getPersistentRDDs.filterNot { case (id, _) => before(id) }
          staged.nonEmpty shouldBe true
          staged.values.foreach(_.unpersist(blocking = true))
          lost = true
        }
        value
      }
    }
    WindowRankOne.withStagedChanges(RecomputeDiff.changes(current, prior, prior.schema)) { changed =>
      RecomputeDiff.write(spark, path, changed, prior.schema, timed = timed, targetScope = Some("v.k IS NOT NULL"))
    }
    lost shouldBe true
    log.update().version shouldBe version + 1L
    val actual = spark.read.format("delta").load(path)
    actual.exceptAll(current).count() shouldBe 0L
    current.exceptAll(actual).count() shouldBe 0L
  }

  it("keeps changed tuples and their day bounds when Dataset grouping columns are omitted") {
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.retainGroupColumns" -> "false")) {
      val prior = sql("SELECT * FROM VALUES (1,'a'),(1,'a'),(2,NULL) AS t(k,v)")
      val fresh = sql("SELECT * FROM VALUES (1,'a'),(2,NULL),(3,'b'),(NULL,'missing') AS t(k,v)")
      val bound = KeyBound.of(fresh, Seq("k")).head
      bound.nulls shouldBe true
      bound.ranges shouldBe Seq(1 -> 1, 2 -> 2, 3 -> 3)
      val actual = RecomputeDiff.changes(fresh, prior, fresh.schema)
      val expected = sql(
        """SELECT * FROM VALUES (1,'a',1L,2L),(3,'b',1L,0L),(NULL,'missing',1L,0L)
          |AS t(k,v,openivm_diff_new_rows,openivm_diff_old_rows)""".stripMargin
      )
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    }
  }

  Seq("clock", "projection").foreach { mode =>
    it(s"keeps large $mode inserts out of the delete join and commits duplicate images with the marker") {
      val name = s"mixed_$mode"
      sql(
        s"CREATE TABLE $name(k BIGINT, v STRING) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true','delta.enableDeletionVectors'='true')"
      )
      sql(s"INSERT INTO $name VALUES (1,NULL),(1,NULL),(2,'old'),(3,'keep')")
      val table   = io.delta.tables.DeltaTable.forName(spark, name)
      val path    = table.detail().select("location").head().getString(0)
      val log     = org.apache.spark.sql.delta.DeltaLog.forTable(spark, path)
      val head    = log.update()
      val old     = spark.read.format("delta").option("versionAsOf", head.version).load(path)
      val added   = spark.range(10, 150010).selectExpr("id k", "md5(cast(id as string)) v")
      val current = added.union(sql("SELECT CAST(k AS BIGINT) k,v FROM VALUES (1,NULL),(3,'keep') t(k,v)"))
      val marker  = DeltaInputRefresh.nextMarker(mode, head).get
      MvCommandHelper.withSessionConf(spark, Map("spark.databricks.delta.history.metricsEnabled" -> "true")) {
        DeltaInputRefresh.withTransaction(spark, marker) {
          org.openivm.spark.analyzer.DeltaWriteTransactions.fenced(head) {
            if (mode == "clock") {
              val diff = RecomputeDiff.changes(current, old, old.schema).persist()
              try RecomputeDiff.write(spark, path, diff, old.schema) shouldBe (2L -> 150001L)
              finally diff.unpersist()
            } else {
              val signed = added
                .selectExpr("k", "v", "cast(1 as decimal(38,0)) openivm_multiplicity")
                .union(
                  sql("SELECT CAST(k AS BIGINT) k,v,cast(-1 as decimal(38,0)) FROM VALUES (1,NULL),(2,'old') t(k,v)")
                )
              NetProjection.write(NetProjection.consolidated(signed), name, path, head.version)((_, _) => None)
            }
          }
        }
      }
      val after = log.update()
      after.version shouldBe head.version + 1L
      after.transactions(marker.appId) shouldBe marker.version
      DeltaInputRefresh.provesTargetInterval(log, head.version, after.version, Some(marker), Some(head)) shouldBe true
      val actual = spark.read.format("delta").load(path)
      actual.exceptAll(current).count() shouldBe 0L
      current.exceptAll(actual).count() shouldBe 0L
      val feed =
        spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", after.version).load(path)
      val deleted  = feed.where("_change_type='delete'").select("k", "v")
      val inserted = feed.where("_change_type='insert'").select("k", "v")
      deleted.count() shouldBe 3L
      deleted.exceptAll(old.where("k <> 3")).count() shouldBe 0L
      inserted.count() shouldBe 150001L
      inserted.exceptAll(current.where("k <> 3")).count() shouldBe 0L
      table.history(1).selectExpr("operationMetrics['numSourceRows']").head().getString(0) shouldBe "150001"
    }
  }

  it("keeps a small deletion-vector diff and the next append to one new data file each") {
    val path = new java.io.File(warehouseDir, "diff_writers").getAbsolutePath
    val settings = Map(
      "spark.sql.shuffle.partitions"                  -> "8",
      "spark.sql.adaptive.coalescePartitions.enabled" -> "false",
      "spark.sql.autoBroadcastJoinThreshold"          -> "10485760"
    )
    MvCommandHelper.withSessionConf(spark, settings) {
      def rows(start: Long, end: Long) =
        spark.range(start, end).selectExpr("md5(cast(id as string)) k", "if(id % 2 = 0, null, 'label') v")
      rows(0L, 1000L)
        .coalesce(1)
        .write
        .format("delta")
        .option("delta.enableDeletionVectors", "true")
        .option("delta.enableChangeDataFeed", "true")
        .save(path)
      val log = org.apache.spark.sql.delta.DeltaLog.forTable(spark, path)
      Seq((7L, 1129L, 7L), (7L, 1258L, 0L)).foreach { case (start, end, deleted) =>
        val before  = log.update().version
        val prior   = spark.read.format("delta").option("versionAsOf", before).load(path)
        val current = rows(start, end)
        val changed = RecomputeDiff.changes(current, prior, prior.schema).persist()
        try RecomputeDiff.write(spark, path, changed, prior.schema) shouldBe (deleted -> 129L)
        finally changed.unpersist()
        log.update().version shouldBe before + 1L
        val actions = log.getChanges(before + 1L, failOnDataLoss = true).next()._2
        actions.collect {
          case f: org.apache.spark.sql.delta.actions.AddFile if f.deletionVector == null => f
        } should have size 1
        val actual = spark.read.format("delta").load(path)
        actual.exceptAll(current).count() shouldBe 0L
        current.exceptAll(actual).count() shouldBe 0L
      }
    }
  }

  it("recomputes and writes only the differing rows when planning the program costs more than the load") {
    setUp("r", "star_rows")
    setLoadMs("star_rows", 0L)
    change("r")
    refreshMv("star_rows")
    assertMvCorrect("star_rows", query("r", "_raw"))
    steps("star_rows") should contain("recompute_diff")
    // Signed zeros stay apart: the stored rows carry the sign the query over the same sources gives.
    def signedZeros(relation: String): Seq[String] =
      // Filtered in Scala: Parquet's row-group statistics order -0.0 below 0.0 and skip it for `= 0`.
      sql(s"SELECT CAST(weight AS STRING) FROM $relation")
        .collect()
        .toSeq
        .flatMap(r => Option(r.getString(0)))
        .filter(w => w == "0.0" || w == "-0.0")
        .sorted
    signedZeros("star_rows") shouldBe signedZeros(s"(${query("r", "")})")

    sql("INSERT INTO r_events_raw VALUES (2, 11, 1D), (2, 11, 1D)")
    sql("DELETE FROM r_households_raw WHERE household_id = 3")
    sources.foreach { case (name, _) => refreshMv(s"r_$name") }
    refreshMv("star_rows")
    assertMvCorrect("star_rows", query("r", "_raw"))
    // Only the differing rows are written.
    val written = sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .toSeq
      .filter(r =>
        r.getAs[String]("view_name").endsWith("star_rows") && r.getAs[String]("step_name") == "recompute_diff"
      )
      .map(_.getAs[String]("detail"))
    written should have size 2
    val appended = "appended_rows=(\\d+)".r.findFirstMatchIn(written.last).map(_.group(1).toLong).get
    appended should (be > 0L and be < sql("SELECT count(*) FROM star_rows").head().getLong(0))
  }

  it("reads changed and quiet direct inputs at the collected versions during a measured recompute") {
    sql("CREATE TABLE cut_fact(k INT, v INT) USING DELTA")
    sql("CREATE TABLE cut_labels(k INT, label STRING) USING DELTA")
    sql("INSERT INTO cut_fact VALUES (1,10)")
    sql("INSERT INTO cut_labels VALUES (1,'one')")
    val view = "cut_projection"
    val body = "SELECT f.k, f.v, d.label FROM cut_fact f JOIN cut_labels d ON f.k=d.k"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL AS $body")
    val stored = MvCatalog.lookup(spark, id(view)).get
    MvCatalog.upsert(
      spark,
      stored.copy(properties =
        stored.properties ++ Map(
          RecomputeDiff.ProgramMsProperty -> "50000@1",
          RecomputeDiff.LoadMsProperty    -> "1"
        )
      )
    )
    sql("INSERT INTO cut_fact VALUES (1,20),(2,30)")
    CommandConcurrencyInjection.withAfterRefreshCollect {
      sql("INSERT INTO cut_fact VALUES (1,40)")
      sql("INSERT INTO cut_labels VALUES (2,'two')")
    }(refreshMv(view))
    steps(view) should contain("recompute_diff_measured")
    assertMvCorrect(view, "SELECT * FROM VALUES (1,10,'one'),(1,20,'one') AS v(k,v,label)")
    refreshMv(view)
    assertMvCorrect(view, body)
  }

  it("reads direct sources at the consumed cut when commits land after collection") {
    seed("d")
    val view  = "star_direct"
    val query = this.query("d", "_raw")
    sql(s"CREATE MATERIALIZED VIEW $view AS $query")
    // Only an actual diff write records this step, not a recompute that fell back.
    def recomputes = steps(view).count(_ == "recompute_diff")
    // One changed and one quiet input commit after collection. The view must not
    // contain them yet, and the next refresh, by the program, must apply them once.
    def refreshWithLateCommits(units: Double, household: Long): Unit = {
      val before = recomputes
      CommandConcurrencyInjection.withAfterRefreshCollect {
        sql(s"INSERT INTO d_events_raw VALUES (0, 0, ${units}D), (0, 0, ${units}D)")
        sql(s"INSERT INTO d_households_raw VALUES (0, $household, 2.0D)")
      }(refreshMv(view))
      val written = recomputes
      written should be > before
      sql(s"SELECT * FROM $view WHERE units = ${units}D OR household_key = $household").count() shouldBe 0L
      setProperties(
        view,
        RecomputeDiff.ProgramMsProperty   -> "1@1",
        RecomputeDiff.RecomputeMsProperty -> Long.MaxValue.toString,
        RecomputeDiff.LoadMsProperty      -> (Long.MaxValue / 8).toString
      )
      refreshMv(view)
      recomputes shouldBe written
      assertMvCorrect(view, query)
    }

    // The recompute chosen because planning the program costs more than the load.
    setLoadMs(view, 0L)
    sql("INSERT INTO d_events_raw VALUES (6, 2, 1D)")
    sql("UPDATE d_accounts_raw SET offer = 'o7' WHERE account_id = 3")
    refreshWithLateCommits(7.0, 200L)

    // The recompute chosen by the recorded costs.
    setProperties(view, RecomputeDiff.ProgramMsProperty -> "50000@1", RecomputeDiff.RecomputeMsProperty -> "1")
    sql("INSERT INTO d_events_raw VALUES (5, 3, 1D)")
    sql("UPDATE d_accounts_raw SET offer = 'o8' WHERE account_id = 1")
    refreshWithLateCommits(8.0, 201L)
  }

  it("counts running the program as well as planning it") {
    // int_customer_status_transaction on SF100: analysis under 2.5 s, a 10.2 s load, an 87 s program.
    RecomputeDiff.worthwhile(analysisMs = 1500L, loadMs = 10153L) shouldBe true
    // TPC-DI gold.fact_market_history: 42 ms of analysis against a 214 s load.
    RecomputeDiff.worthwhile(analysisMs = 42L, loadMs = 214000L) shouldBe false
    RecomputeDiff.worthwhile(analysisMs = 1500L, loadMs = -1L) shouldBe false
  }

  it("prices the same work on both sides of a terminal atomic merge") {
    val load = Map(RecomputeDiff.LoadMsProperty -> "3000")
    def choice(properties: Map[String, String], beforeMerge: Option[Long]) = {
      val program = RecomputeDiff.programCost(8500L, 2, properties, beforeMerge)
      RecomputeDiff.measuredChoice(properties.updated(RecomputeDiff.ProgramMsProperty, program), 2)
    }
    choice(load, Some(4500L)) shouldBe None
    choice(load, None) shouldBe Some(8500L -> 6000L)
    choice(load, Some(6500L)) shouldBe Some(6500L -> 6000L)
    val measured = load.updated(RecomputeDiff.RecomputeMsProperty, "7000")
    choice(measured, Some(4500L)) shouldBe Some(8500L -> 7000L)
    choice(load.updated("openivm.refresh.recomputeDiffMs", "9000"), Some(4500L)) shouldBe None
  }

  it("takes the path whose recorded cost is lower, without compiling the program for the recompute") {
    setUp("m", "star_measured")
    setLoadMs("star_measured", Long.MaxValue / 8)
    def properties = MvCatalog.lookup(spark, id("star_measured")).get.properties
    def setProperties(values: (String, String)*): Unit = {
      val stored = MvCatalog.lookup(spark, id("star_measured")).get
      MvCatalog.upsert(spark, stored.copy(properties = stored.properties ++ values))
    }
    def count(step: String) = steps("star_measured").count(_ == step)

    // The program runs and records its cost with the number of changed sources.
    change("m")
    refreshMv("star_measured")
    assertMvCorrect("star_measured", query("m", "_raw"))
    properties(RecomputeDiff.ProgramMsProperty) should fullyMatch regex "\\d+@5"
    count("generate_refresh_sql.compile") shouldBe 1

    // A program that cost more than twice the load: recompute without compiling.
    setProperties(RecomputeDiff.ProgramMsProperty -> "50000@5", RecomputeDiff.LoadMsProperty -> "1000")
    sql("INSERT INTO m_events_raw VALUES (3, 2, 4D), (3, 2, 4D)")
    sql("UPDATE m_accounts_raw SET offer = 'o9' WHERE account_id = 1")
    sources.foreach { case (name, _) => refreshMv(s"m_$name") }
    refreshMv("star_measured")
    assertMvCorrect("star_measured", query("m", "_raw"))
    count("recompute_diff_measured") shouldBe 1
    count("generate_refresh_sql.compile") shouldBe 1
    properties.get(RecomputeDiff.RecomputeMsProperty).map(_.toLong) should not be empty
    properties(RecomputeDiff.ProgramMsProperty) shouldBe "50000@5"

    // Only the events changed this time: a fifth of the recorded program.
    // A recompute that cost more hands the refresh back to the program.
    setProperties(RecomputeDiff.RecomputeMsProperty -> "20000")
    sql("DELETE FROM m_events_raw WHERE units = 4D")
    refreshMv("m_events")
    refreshMv("star_measured")
    assertMvCorrect("star_measured", query("m", "_raw"))
    count("recompute_diff_measured") shouldBe 1
    count("generate_refresh_sql.compile") shouldBe 2
    properties(RecomputeDiff.ProgramMsProperty) should fullyMatch regex "\\d+@1"
  }

  it("keeps the compiled program when the load costs more than planning it") {
    setUp("k", "star_kept")
    setLoadMs("star_kept", Long.MaxValue / 8)
    change("k")
    refreshMv("star_kept")
    assertMvCorrect("star_kept", query("k", "_raw"))
    steps("star_kept") should not contain "recompute_diff"
  }

  it("restates a view with costs recorded under interim names in place and still reads them") {
    sql("CREATE TABLE interim_src(k INT, v INT) USING DELTA")
    sql("INSERT INTO interim_src VALUES (1, 4), (2, 9)")
    val body                    = "SELECT k, SUM(v) AS total FROM interim_src GROUP BY k"
    def create(clauses: String) = sql(s"CREATE OR REPLACE MATERIALIZED VIEW interim_costs $clauses AS $body")
    def stored                  = MvCatalog.lookup(spark, id("interim_costs")).getOrElse(fail("Missing interim_costs"))
    create("TBLPROPERTIES ('team' = 'a')")
    val costs = Seq(RecomputeDiff.LoadMsProperty, RecomputeDiff.ProgramMsProperty, RecomputeDiff.RecomputeMsProperty)
    val interim = Map(
      "openivm.create.loadMs"           -> "1000",
      "openivm.refresh.programMs"       -> "50000@1",
      "openivm.refresh.recomputeDiffMs" -> "20"
    )
    MvCatalog.upsert(
      spark,
      stored.copy(properties = stored.properties -- costs - RecomputeDiff.InternalNames._1 ++ interim)
    )
    RecomputeDiff.measuredChoice(stored.properties, changedSources = 1) shouldBe Some(50000L -> 20L)

    val before = stored
    create("TBLPROPERTIES ('team' = 'a')")
    stored shouldBe before
    create("TBLPROPERTIES ('team' = 'a') REFRESH POLICY FULL")
    (stored.location, stored.refreshPolicy) shouldBe (before.location -> RefreshPolicy.Full)

    // A statement that sets an interim name itself, or changes a user key, still redefines.
    create("TBLPROPERTIES ('team' = 'a', 'openivm.create.loadMs' = '5') REFRESH POLICY FULL")
    stored.location should not be before.location
    stored.properties.get("openivm.create.loadMs") shouldBe Some("5")
    val kept = stored.location
    create("TBLPROPERTIES ('team' = 'b', 'openivm.create.loadMs' = '5') REFRESH POLICY FULL")
    stored.location should not be kept
    stored.properties.get("team") shouldBe Some("b")
    // This view records its cost under the internal name, so dropping the user's key redefines it.
    val owned = stored.location
    create("TBLPROPERTIES ('team' = 'b') REFRESH POLICY FULL")
    stored.location should not be owned
    stored.properties.get("openivm.create.loadMs") shouldBe None
    sql("INSERT INTO interim_src VALUES (1, 5), (3, 2)")
    refreshMv("interim_costs")
    assertMvCorrect("interim_costs", body)
  }

  it("restates a view refreshed after its interim costs were recorded in place") {
    setUp("x", "star_mixed")
    def stored = MvCatalog.lookup(spark, id("star_mixed")).getOrElse(fail("Missing star_mixed"))
    val costs  = Seq(RecomputeDiff.LoadMsProperty, RecomputeDiff.ProgramMsProperty, RecomputeDiff.RecomputeMsProperty)
    val interim = Map(
      "openivm.create.loadMs"           -> (Long.MaxValue / 8).toString,
      "openivm.refresh.programMs"       -> "1@5",
      "openivm.refresh.recomputeDiffMs" -> (Long.MaxValue / 8).toString
    )
    MvCatalog.upsert(
      spark,
      stored.copy(properties = stored.properties -- costs - RecomputeDiff.InternalNames._1 ++ interim)
    )
    change("x")
    refreshMv("star_mixed")
    assertMvCorrect("star_mixed", query("x", "_raw"))
    stored.properties.keySet should contain(RecomputeDiff.ProgramMsProperty)

    def create(clauses: String) = sql(s"CREATE OR REPLACE MATERIALIZED VIEW star_mixed $clauses AS ${query("x", "")}")
    val before                  = stored.location
    create("")
    stored.location shouldBe before
    create("REFRESH POLICY FULL")
    (stored.location, stored.refreshPolicy) shouldBe (before -> RefreshPolicy.Full)
    create("TBLPROPERTIES ('team' = 'b') REFRESH POLICY FULL")
    stored.location should not be before
  }
}
