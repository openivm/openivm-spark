package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A global ROW_NUMBER over a per-key dedupe: ranks hold while no key enters or leaves. */
class OrdinalHeldRanksCdfSpec extends IvmParitySpecBase("ordinal-held-ranks") with CdfMode {
  override protected def compiledProgramOnly: Boolean = true

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                               -> "true",
    "spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true"
  )

  private val columns = Seq("member_key", "id", "name", "weight")

  private def define(source: String): String =
    s"""WITH scored AS (
       |  SELECT id, name, weight, seen,
       |    COUNT(*) OVER (PARTITION BY id, name) AS cnt_name,
       |    COUNT(*) OVER (PARTITION BY id, name, weight) AS cnt_combo
       |  FROM $source
       |), members AS (
       |  SELECT id, name, weight FROM (
       |    SELECT id, name, weight, ROW_NUMBER() OVER (
       |      PARTITION BY id ORDER BY cnt_name DESC, cnt_combo DESC, seen DESC, name ASC NULLS FIRST, weight ASC NULLS FIRST) AS rn
       |    FROM scored
       |  ) AS s WHERE rn = 1
       |), combined AS (
       |  SELECT id, name, weight, 1 AS src_priority FROM members
       |  UNION ALL
       |  SELECT CAST(-2147483648 AS INT) AS id, CAST('Unknown' AS STRING) AS name, CAST(0 AS DOUBLE) AS weight,
       |    2 AS src_priority
       |), deduped AS (
       |  SELECT id, name, weight, ROW_NUMBER() OVER (PARTITION BY id ORDER BY src_priority NULLS FIRST) AS rn
       |  FROM combined
       |)
       |SELECT CAST(ROW_NUMBER() OVER (ORDER BY id NULLS FIRST) AS INT) AS member_key, id,
       |  COALESCE(NULLIF(name, ''), 'Unknown') AS name, weight
       |FROM deduped WHERE rn = 1""".stripMargin

  private def child(view: String) = s"SELECT member_key, id, name FROM $view WHERE member_key > 1"

  /** Ten members, the NULL key and the fixed one among them, after `before` members with negative ids. */
  private def create(source: String, view: String, before: Int = 0): Unit = {
    sql(s"CREATE TABLE $source(id INT, name STRING, weight DOUBLE, seen INT) USING DELTA")
    sql(
      s"""INSERT INTO $source VALUES (NULL,'nobody',1.5,1),(1,'ann',1.0,1),(2,'bob',0.0,1),(2,'bob',0.0,2),
           |(3,'cy',3.0,1),(5,'n1',5.0,1),(6,'flo',6.0,1),(7,'gus',7.0,1),(8,'hal',8.0,1),(10,'jo',10.0,1)""".stripMargin
    )
    if (before > 0)
      sql(s"INSERT INTO $source SELECT CAST(-id - 1 AS INT), concat('m', id), 0.5D, 1 FROM range($before)")
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS ${define(source)}")
  }

  private def bytes(name: String) = s"CAST(CAST($name AS BINARY) AS STRING)"

  /** Every row as the bytes it stores: SQL equality hides the sign of zero, and case under some collations. */
  private def stored(rows: DataFrame): Seq[String] =
    rows
      .selectExpr(
        s"concat_ws('|', CAST(member_key AS STRING), coalesce(CAST(id AS STRING), 'null'), ${bytes("name")}, " +
          "CAST(weight AS STRING))"
      )
      .collect()
      .map(_.getString(0))
      .sorted
      .toSeq

  private def steps(view: String, step: String): Int =
    RefreshProfileCatalog.scanAll(spark).count(r => r.viewName.endsWith(view) && r.stepName == step)

  /** Checks `view` after the commit that followed `start` and returns the images its change feed has of each id. */
  private def published(source: String, view: String, start: Long): Map[Option[Int], Seq[String]] = {
    mvDataVersion(view) shouldBe start + 1
    assertMvCorrect(view, define(source))
    val current = spark.table(view).select(columns.head, columns.tail: _*)
    stored(current) shouldBe stored(spark.sql(define(source)))
    val path = mvDataLocation(view)
    val previous =
      spark.read.format("delta").option("versionAsOf", start).load(path).select(columns.head, columns.tail: _*)
    val changes =
      spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", start + 1).load(path)
    def images(kinds: String) = changes.where(s"_change_type IN ($kinds)").select(columns.head, columns.tail: _*)
    withClue("the change feed leads from the previous rows to the current ones: ") {
      stored(previous.union(images("'insert','update_postimage'"))) shouldBe
        stored(current.union(images("'delete','update_preimage'")))
    }
    changes
      .selectExpr(
        "id",
        s"concat_ws(':', _change_type, CAST(member_key AS STRING), ${bytes("name")}, CAST(weight AS STRING)) AS image"
      )
      .collect()
      .toSeq
      .groupBy(r => if (r.isNullAt(0)) Option.empty[Int] else Some(r.getInt(0)))
      .map { case (id, rows) => id -> rows.map(_.getString(1)).sorted }
  }

  /** The rows the last refresh by `refreshed` shuffled. */
  private var shuffled = 0L

  /** Refreshes `view` and its consumer. `held` says whether every changed key kept its stored ranks. */
  private def refreshed(source: String, view: String, held: Boolean): Map[Option[Int], Seq[String]] = {
    val start   = mvDataVersion(view)
    val repairs = steps(view, "ordinal_suffix_repair")
    val kept    = steps(view, "ordinal_held_ranks")
    val written = new java.util.concurrent.atomic.AtomicLong()
    val tasks = new SparkListener {
      override def onTaskEnd(end: SparkListenerTaskEnd): Unit =
        Option(end.taskMetrics).foreach(m => written.addAndGet(m.shuffleWriteMetrics.recordsWritten))
    }
    OpenIvmCostCountBus.drain(spark.sparkContext)
    spark.sparkContext.addSparkListener(tasks)
    try {
      refreshMv(view)
      OpenIvmCostCountBus.drain(spark.sparkContext)
    } finally spark.sparkContext.removeSparkListener(tasks)
    shuffled = written.get()
    steps(view, "ordinal_suffix_repair") shouldBe repairs + 1
    withClue("replaced the changed keys at their stored ranks: ") {
      steps(view, "ordinal_held_ranks") shouldBe kept + (if (held) 1 else 0)
    }
    val images = published(source, view, start)
    refreshMv(s"${view}_child")
    assertMvCorrect(s"${view}_child", child(view))
    images
  }

  it("replaces only the rows of changed keys while no key enters or leaves") {
    create("held_profiles", "held_members")
    sql(s"CREATE MATERIALIZED VIEW held_members_child AS ${child("held_members")}")
    // A newer row wins for one key and a rename changes another.
    sql("INSERT INTO held_profiles VALUES (3,'cyrus',3.5,2)")
    sql("UPDATE held_profiles SET name='joan' WHERE id=10")
    refreshed("held_profiles", "held_members", held = true) shouldBe Map(
      Some(3)  -> Seq("delete:5:cy:3.0", "insert:5:cyrus:3.5"),
      Some(10) -> Seq("delete:10:jo:10.0", "insert:10:joan:10.0")
    )
    // A row that loses its partition still names its key, whose row is replaced by an equal one.
    sql("INSERT INTO held_profiles VALUES (2,'robert',2.0,0),(NULL,'nobody',1.5,1)")
    refreshed("held_profiles", "held_members", held = true).keySet shouldBe Set(Some(2), None)
    // Neither a comparison without case nor one of numbers sees these changes.
    sql("UPDATE held_profiles SET name='N1' WHERE id=5")
    sql("UPDATE held_profiles SET weight=CAST('-0.0' AS DOUBLE) WHERE id=2 AND weight=0")
    refreshed("held_profiles", "held_members", held = true) shouldBe Map(
      Some(2) -> Seq("delete:4:bob:0.0", "insert:4:bob:-0.0"),
      Some(5) -> Seq("delete:6:n1:5.0", "insert:6:N1:5.0")
    )
    stored(spark.table("held_members")) should contain allOf ("4|2|bob|-0.0", "6|5|N1|5.0")
  }

  it("renumbers from the first key that enters or leaves and replaces changed keys before it") {
    create("moved_profiles", "moved_members")
    sql(s"CREATE MATERIALIZED VIEW moved_members_child AS ${child("moved_members")}")
    // A new key in the middle shifts the keys after it. A changed key before it keeps its rank.
    sql("INSERT INTO moved_profiles VALUES (4,'dee',4.0,1),(1,'anna',1.0,2)")
    val entered = refreshed("moved_profiles", "moved_members", held = false)
    entered.keySet shouldBe Set(Some(1), Some(4), Some(5), Some(6), Some(7), Some(8), Some(10))
    entered(Some(1)) shouldBe Seq("delete:3:ann:1.0", "insert:3:anna:1.0")
    entered(Some(4)) shouldBe Seq("insert:6:dee:4.0")
    entered(Some(5)) shouldBe Seq("delete:6:n1:5.0", "insert:7:n1:5.0")
    // A key after every stored one moves no rank.
    sql("INSERT INTO moved_profiles VALUES (11,'kim',11.0,1)")
    sql("UPDATE moved_profiles SET weight=2.5 WHERE id=2")
    refreshed("moved_profiles", "moved_members", held = false) shouldBe Map(
      Some(2)  -> Seq("delete:4:bob:0.0", "insert:4:bob:2.5"),
      Some(11) -> Seq("insert:12:kim:11.0")
    )
    // A key that leaves closes its gap.
    sql("DELETE FROM moved_profiles WHERE id=7")
    sql("UPDATE moved_profiles SET name='cyd' WHERE id=3")
    val left = refreshed("moved_profiles", "moved_members", held = false)
    left.keySet shouldBe Set(Some(3), Some(7), Some(8), Some(10), Some(11))
    left(Some(3)) shouldBe Seq("delete:5:cy:3.0", "insert:5:cyd:3.0")
    left(Some(7)) shouldBe Seq("delete:9:gus:7.0")
    steps("moved_members", "ordinal_suffix_only") shouldBe 0
    // The NULL key sorts first, so every rank follows it.
    sql("DELETE FROM moved_profiles WHERE id IS NULL")
    val shifted = refreshed("moved_profiles", "moved_members", held = false)
    steps("moved_members", "ordinal_suffix_only") shouldBe 1
    shifted.keySet shouldBe
      Set(None, Some(-2147483648), Some(1), Some(2), Some(3), Some(4), Some(5), Some(6), Some(8), Some(10), Some(11))
    // A change strictly after every stored key must not publish the unchanged prefix.
    sql("INSERT INTO moved_profiles VALUES (12,'lou',12.0,1)")
    refreshed("moved_profiles", "moved_members", held = false).keySet shouldBe Set(Some(12))
    steps("moved_members", "ordinal_suffix_only") shouldBe 2
    // A key that loses a row below the dedupe keeps its one row above it.
    sql("DELETE FROM moved_profiles WHERE id=2 AND seen=1")
    refreshed("moved_profiles", "moved_members", held = true).keySet shouldBe Set(Some(2))
  }

  it("replaces the changed keys of a target too large to carry") {
    val cost    = "spark.sql.files.openCostInBytes"
    val initial = spark.conf.getOption(cost)
    try {
      // No target fits this budget, so none is carried into a new file. The view records its settings.
      spark.conf.set(cost, "1")
      create("large_profiles", "large_members")
      sql(s"CREATE MATERIALIZED VIEW large_members_child AS ${child("large_members")}")
      sql("UPDATE large_profiles SET name='N1' WHERE id=5")
      sql("UPDATE large_profiles SET weight=CAST('-0.0' AS DOUBLE) WHERE id=2")
      refreshed("large_profiles", "large_members", held = true) shouldBe Map(
        Some(2) -> Seq("delete:4:bob:0.0", "insert:4:bob:-0.0"),
        Some(5) -> Seq("delete:6:n1:5.0", "insert:6:N1:5.0")
      )
      // The stored rows of the last refresh are now removed rows of their file.
      sql("INSERT INTO large_profiles VALUES (6,'flora',6.5,2)")
      refreshed("large_profiles", "large_members", held = true) shouldBe Map(
        Some(6) -> Seq("delete:7:flo:6.0", "insert:7:flora:6.5")
      )
      sql("INSERT INTO large_profiles VALUES (9,'ira',9.0,1),(1,'anna',1.0,2)")
      val entered = refreshed("large_profiles", "large_members", held = false)
      entered.keySet shouldBe Set(Some(1), Some(9), Some(10))
      entered(Some(10)) shouldBe Seq("delete:10:jo:10.0", "insert:11:jo:10.0")
      sql("DELETE FROM large_profiles WHERE id=3")
      refreshed("large_profiles", "large_members", held = false).keySet shouldBe
        Set(Some(3), Some(5), Some(6), Some(7), Some(8), Some(9), Some(10))
    } finally initial.fold(spark.conf.unset(cost))(spark.conf.set(cost, _))
  }

  it("removes the stored rows of held keys from a large target without shuffling it") {
    val cost    = "spark.sql.files.openCostInBytes"
    val initial = spark.conf.getOption(cost)
    val members = 600
    try {
      spark.conf.set(cost, "1")
      create("wide_profiles", "wide_members", before = members)
      sql(s"CREATE MATERIALIZED VIEW wide_members_child AS ${child("wide_members")}")
      def operation =
        spark
          .sql(s"DESCRIBE HISTORY delta.`${mvDataLocation("wide_members")}` LIMIT 1")
          .head()
          .getAs[String]("operation")
      // An append, an update and a delete below the dedupe: no key enters or leaves.
      sql("INSERT INTO wide_profiles VALUES (3,'cyrus',3.5,2),(-7,'m6',0.5,0)")
      sql("UPDATE wide_profiles SET name='joan' WHERE id=10")
      sql("DELETE FROM wide_profiles WHERE id=2 AND seen=1")
      val held = refreshed("wide_profiles", "wide_members", held = true)
      held(Some(3)) shouldBe Seq(s"delete:${members + 5}:cy:3.0", s"insert:${members + 5}:cyrus:3.5")
      held(Some(10)) shouldBe Seq(s"delete:${members + 10}:jo:10.0", s"insert:${members + 10}:joan:10.0")
      held.keySet shouldBe Set(Some(-7), Some(2), Some(3), Some(10))
      withClue(s"$operation shuffled $shuffled rows of ${spark.table("wide_members").count()}: ") {
        operation shouldBe "WRITE"
        shuffled should be < members.toLong
      }
      sql("UPDATE wide_profiles SET weight=7.5 WHERE id=7")
      refreshed("wide_profiles", "wide_members", held = true) shouldBe Map(
        Some(7) -> Seq(s"delete:${members + 8}:gus:7.0", s"insert:${members + 8}:gus:7.5")
      )
      shuffled should be < members.toLong
    } finally initial.fold(spark.conf.unset(cost))(spark.conf.set(cost, _))
  }

  it("replaces changed keys by key and rank when no predicate can name them") {
    // More keys changed than a predicate can name, or the session is not local: the plan gets no key predicate.
    def write(view: String, keys: String): Map[Option[Int], Seq[String]] = {
      val meta    = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
      val start   = mvDataVersion(view)
      val query   = InlineCTE(alwaysInline = true)(spark.sql(define("keyed_profiles")).queryExecution.analyzed)
      val ordinal = OrdinalSuffix.analyze(query, composite = true).get
      val input = ClockedCdf.Inputs(
        spark,
        meta,
        java.time.Instant.now(),
        null,
        Nil,
        _ => fail("no change feed is read"),
        insertOnly = false,
        _ => false
      )
      val changed = spark.sql(s"SELECT CAST(id AS INT) AS id FROM VALUES $keys AS changed(id)")
      CommandLocalState.withDmlBypass {
        ordinal.write(input, changed, StreamingDatasetAccess.ofRows(spark, ordinal.unnumbered))
      }
      published("keyed_profiles", view, start)
    }
    create("keyed_profiles", "keyed_members", before = 20)
    sql("UPDATE keyed_profiles SET name='N1' WHERE id=5")
    sql("UPDATE keyed_profiles SET weight=CAST('-0.0' AS DOUBLE) WHERE id=2")
    sql("UPDATE keyed_profiles SET name='nobody else' WHERE id IS NULL")
    // The fixed member's key is named too, and its row is replaced like any other.
    write("keyed_members", "(2),(5),(NULL),(-2147483648)") shouldBe Map(
      None              -> Seq("delete:1:nobody:1.5", "insert:1:nobody else:1.5"),
      Some(-2147483648) -> Seq("delete:2:Unknown:0.0", "insert:2:Unknown:0.0"),
      Some(2)           -> Seq("delete:24:bob:0.0", "insert:24:bob:-0.0"),
      Some(5)           -> Seq("delete:26:n1:5.0", "insert:26:N1:5.0")
    )
    sql(s"CREATE MATERIALIZED VIEW keyed_renumbered REFRESH POLICY INCREMENTAL STRICT AS ${define("keyed_profiles")}")
    sql(s"CREATE MATERIALIZED VIEW keyed_rewritten REFRESH POLICY INCREMENTAL STRICT AS ${define("keyed_profiles")}")
    sql("INSERT INTO keyed_profiles VALUES (9,'ira',9.0,1)")
    sql("UPDATE keyed_profiles SET name='n1' WHERE id=5")
    // One commit cannot both replace by key and renumber without a predicate: renumber from the first changed key.
    write("keyed_renumbered", "(5),(9)").keySet shouldBe Set(Some(5), Some(6), Some(7), Some(8), Some(9), Some(10))
    // With more than a quarter of the keys changed the suffix is rewritten once, as before.
    write("keyed_rewritten", "(5),(9),(-1),(-2),(-3),(-4),(-5),(-6)").keySet shouldBe
      (-6 to -1).map(Option(_)).toSet ++ Set(1, 2, 3, 5, 6, 7, 8, 9, 10).map(Option(_))
  }

  it("merges more held ranks than a slice can name with a predicate on the stored rows") {
    val members = 600000
    val changed = 140000
    create("many_profiles", "many_members", before = members)
    sql(s"CREATE MATERIALIZED VIEW many_members_child AS ${child("many_members")}")
    sql(s"UPDATE many_profiles SET weight = 0.75 WHERE id < ${changed - members}")
    refreshMv("many_members")
    steps("many_members", "ordinal_held_ranks") shouldBe 1
    val path = mvDataLocation("many_members")
    spark.sql(s"DESCRIBE HISTORY delta.`$path` LIMIT 1").head().getAs[String]("operation") shouldBe "MERGE"
    val condition = spark
      .sql(s"DESCRIBE HISTORY delta.`$path` LIMIT 1")
      .selectExpr("operationParameters['predicate']")
      .head()
      .getString(0)
    condition should include("getbit")
    val query = spark.sql(define("many_profiles"))
    val view  = spark.table("many_members").select(columns.head, columns.tail: _*)
    view.count() shouldBe members + 10L
    view.exceptAll(query).isEmpty shouldBe true
    view.where("weight = 0.75").count() shouldBe changed.toLong
  }

  // Last: it replaces the session.
  it("publishes the new rows of held keys when Delta rewrites files and data-column change feeds are off") {
    restartSpark(extraSparkConf + (FeatureGate.DeltaEnableDeletionVectorsKey -> "false"))
    spark.conf.set("spark.sql.files.openCostInBytes", "1")
    spark.conf.set("spark.databricks.delta.replaceWhere.dataColumnsWithCDF.enabled", "false")
    create("plain_profiles", "plain_members", before = 30)
    sql(s"CREATE MATERIALIZED VIEW plain_members_child AS ${child("plain_members")}")
    sql("UPDATE plain_profiles SET weight=7.5 WHERE id=7")
    sql("INSERT INTO plain_profiles VALUES (3,'cyrus',3.5,2)")
    refreshed("plain_profiles", "plain_members", held = true) shouldBe Map(
      Some(3) -> Seq("delete:35:cy:3.0", "insert:35:cyrus:3.5"),
      Some(7) -> Seq("delete:38:gus:7.0", "insert:38:gus:7.5")
    )
  }
}
