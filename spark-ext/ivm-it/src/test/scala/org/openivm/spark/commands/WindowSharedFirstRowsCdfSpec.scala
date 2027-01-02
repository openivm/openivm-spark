package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.concurrent.atomic.AtomicLong
import scala.util.Random

/** Several latest-row rankings over one input, joined as fallbacks. A batch that leaves the columns read of every first
  * row alone reads the input once and stops. Otherwise only the partitions whose first row shows something else count.
  */
class WindowSharedFirstRowsCdfSpec extends IvmParitySpecBase("window-shared-first-rows") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey          -> "true",
    FeatureGate.StateSyncAsyncEnabledKey   -> "false",
    "spark.sql.autoBroadcastJoinThreshold" -> "10485760"
  )
  private val hash = "0123456789abcdef0123456789abcdef"
  private val policy =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  private def bestMatch(profile: String, arms: String, orders: Seq[String], where: String = "TRUE"): String = {
    def latest(keys: String, order: String, filter: String = "TRUE") =
      s"""SELECT $keys, home FROM (
         |  SELECT $keys, home, ROW_NUMBER() OVER (PARTITION BY $keys ORDER BY $order) AS rn
         |  FROM $profile WHERE $filter
         |) t WHERE rn = 1""".stripMargin
    s"""WITH exact_best AS (${latest("account, loyalty", orders(0))}),
       |sub_best AS (${latest("account", orders(1), where)}),
       |tenant_best AS (${latest("loyalty", orders(2))}),
       |arms AS (SELECT DISTINCT account, loyalty FROM $arms),
       |joined AS (
       |  SELECT a.account, a.loyalty, COALESCE(e.home, s.home, t.home, -1) AS home,
       |    ROW_NUMBER() OVER (
       |      PARTITION BY a.account
       |      ORDER BY CASE WHEN e.home IS NOT NULL THEN 1 WHEN s.home IS NOT NULL THEN 2
       |        WHEN t.home IS NOT NULL THEN 3 ELSE 4 END, a.loyalty ASC NULLS FIRST
       |    ) AS rn
       |  FROM arms a
       |  LEFT JOIN exact_best e ON a.account = e.account AND a.loyalty = e.loyalty
       |  LEFT JOIN sub_best s ON a.account = s.account
       |  LEFT JOIN tenant_best t ON a.loyalty = t.loyalty
       |)
       |SELECT account, loyalty, home FROM joined WHERE rn = 1""".stripMargin
  }

  private def create(profile: String, arms: String): Unit = {
    sql(s"CREATE TABLE $profile (account STRING, loyalty STRING, home INT, started INT, note STRING) USING DELTA")
    sql(s"CREATE TABLE $arms (account STRING, loyalty STRING) USING DELTA")
  }

  /** The window steps of a refresh and the rows its tasks read from files. */
  private def refresh(view: String, query: String, outcomes: String*): (Seq[(String, String)], Long) = {
    val read = new AtomicLong()
    val tasks = new SparkListener {
      override def onTaskEnd(end: SparkListenerTaskEnd): Unit =
        Option(end.taskMetrics).foreach(m => read.addAndGet(m.inputMetrics.recordsRead))
    }
    val sc = spark.sparkContext
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(tasks)
    val receipt =
      try {
        val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
        OpenIvmCostCountBus.drain(sc)
        row
      } finally sc.removeSparkListener(tasks)
    (if (outcomes.isEmpty) Seq("incremental_executed") else outcomes) should contain(receipt.getAs[String]("outcome"))
    assertMvCorrect(view, query)
    val steps = RefreshProfileCatalog
      .scanAll(spark)
      .filter(s => s.refreshId == receipt.getAs[String]("refresh_id") && s.stepName.startsWith("window"))
      .sortBy(_.stepOrder)
      .map(s => s.stepName -> s.detail)
    steps -> read.get()
  }
  private def scope(steps: Seq[(String, String)]): Option[String] =
    steps.collectFirst { case ("window_execution_scope", detail) => detail }

  it("reads the input once and stops when no first row shows another value") {
    create("quiet_profile", "quiet_arms")
    val accounts = 20000L
    sql(s"""INSERT INTO quiet_profile SELECT concat('a', id), concat('h', id % 5000), CAST(id % 5000 AS INT), 1, 'old'
           |FROM range($accounts)""".stripMargin)
    sql(s"INSERT INTO quiet_arms SELECT concat('a', id), concat('h', id % 5000) FROM range($accounts)")
    val query = bestMatch("quiet_profile", "quiet_arms", Seq.fill(3)("started DESC, note DESC, home DESC"))
    sql(s"CREATE MATERIALIZED VIEW quiet_view $policy AS $query")
    val version = mvDataVersion("quiet_view")

    // Later versions of the same homes, one of them an update in place, and an earlier one of another home.
    sql(
      "INSERT INTO quiet_profile SELECT concat('a', id), concat('h', id), CAST(id AS INT), 2, 'new' FROM range(50)"
    )
    sql("UPDATE quiet_profile SET started = 3 WHERE account = 'a7' AND started = 2")
    sql("INSERT INTO quiet_profile VALUES ('a9', 'h9', 77, 0, 'late')")
    val (quiet, read) = refresh("quiet_view", query)
    withClue(s"read=$read $quiet: ") {
      quiet.count(_._1 == "window_touched_rows_stage") shouldBe 1
      val probes =
        quiet.map(_._1).dropWhile(_ != "window_input_changes_stage").takeWhile(_ != "window_touched_rows_stage")
      probes.headOption shouldBe Some("window_input_changes_stage")
      probes.count(_ == "window_domain_stage") shouldBe 0
      scope(quiet) shouldBe Some("scope=affected_partitions;changed_keys=0;selected_rows=0")
      read should be < accounts * 2
    }
    mvDataVersion("quiet_view") shouldBe version

    // One household moves: only its account and the accounts of that household are read again.
    sql("INSERT INTO quiet_profile VALUES ('a11', 'h11', 500, 9, 'moved'), ('a12', 'h12', 12, 9, 'same')")
    val (moved, _) = refresh("quiet_view", query)
    withClue(s"$moved: ") {
      scope(moved) shouldBe Some("scope=affected_partitions;changed_keys=1;selected_rows=4")
    }
  }

  it("equals a recompute over random batches of inserts, updates and deletes") {
    val random = new Random(20261227L)
    create("random_profile", "random_arms")
    def pick(values: String*): String = values(random.nextInt(values.size))
    def account                       = pick("'a'", "'b'", "'c'", "'d'", "'e'", "'A'", "'a '", "NULL")
    def loyalty                       = pick("'x'", "'y'", "'z'", "NULL")
    def profile =
      s"($account, $loyalty, ${pick("1", "2", "3", "NULL")}, ${pick("1", "2", "3", "4", "NULL")}, ${pick("'n'", "'m'", "'hidden'", "NULL")})"
    def rows(n: Int, row: => String) = Seq.fill(n)(row).mkString(", ")
    sql(s"INSERT INTO random_profile VALUES ${rows(14, profile)}")
    sql(s"INSERT INTO random_arms VALUES ${rows(12, s"($account, $loyalty)")}")
    // `home` decides last, so rows that still tie show the same values.
    val query = bestMatch(
      "random_profile",
      "random_arms",
      Seq(
        "started DESC, home DESC",
        "started ASC NULLS LAST, home ASC NULLS FIRST",
        "started DESC NULLS FIRST, home DESC NULLS FIRST"
      ),
      where = "note <> 'hidden'"
    )
    sql(s"CREATE MATERIALIZED VIEW random_view $policy AS $query")
    var stopped = 0
    var shared  = 0
    (1 to 24).foreach { batch =>
      val changes = Seq.fill(1 + random.nextInt(3)) {
        random.nextInt(7) match {
          case 0 | 1 | 2 => s"INSERT INTO random_profile VALUES ${rows(1 + random.nextInt(2), profile)}"
          case 3 =>
            s"UPDATE random_profile SET started = ${pick("0", "5", "NULL")} WHERE account <=> $account AND loyalty <=> $loyalty"
          case 4 => s"UPDATE random_profile SET note = ${pick("'n'", "'hidden'")} WHERE account <=> $account"
          case 5 => s"DELETE FROM random_profile WHERE account <=> $account AND started <=> ${pick("1", "2", "5")}"
          case _ => s"INSERT INTO random_arms VALUES ($account, $loyalty)"
        }
      }
      changes.foreach(sql(_))
      withClue(s"batch $batch: ${changes.mkString("; ")}: ") {
        val steps = refresh(
          "random_view",
          query,
          "incremental_executed",
          "no_pending_deltas",
          "noop_fast_exit",
          "cdf_net_zero_skip"
        )._1
        if (steps.exists(_._1 == "window_touched_rows_stage")) shared += 1
        if (scope(steps).contains("scope=affected_partitions;changed_keys=0;selected_rows=0")) stopped += 1
      }
    }
    withClue(s"shared=$shared stopped=$stopped: ") {
      shared should be > 10
      stopped should be > 0
      stopped should be < shared
    }
  }

  it("keeps a tie between first rows that show different values on the checked path") {
    create("tied_profile", "tied_arms")
    sql("INSERT INTO tied_profile VALUES ('a', 'x', 1, 1, 'n'), ('b', 'y', 2, 1, 'n')")
    sql("INSERT INTO tied_arms VALUES ('a', 'x'), ('b', 'y')")
    val query = bestMatch("tied_profile", "tied_arms", Seq.fill(3)("started DESC"))
    Incrementalization.asOlderEngine(sql(s"CREATE MATERIALIZED VIEW tied_view $policy AS $query"))
    // Equal values may tie: either row is the first one.
    sql("INSERT INTO tied_profile VALUES ('a', 'x', 1, 1, 'again')")
    scope(refresh("tied_view", query)._1) shouldBe Some(
      "scope=affected_partitions;changed_keys=0;selected_rows=0"
    )
    val version = mvDataVersion("tied_view")
    sql("INSERT INTO tied_profile VALUES ('b', 'y', 3, 1, 'other')")
    val failure = intercept[Exception](sql("REFRESH MATERIALIZED VIEW tied_view").collect())
    failure.getMessage should include("Ambiguous")
    mvDataVersion("tied_view") shouldBe version
    sql("DELETE FROM tied_profile WHERE home = 2")
    refresh("tied_view", query)
  }

  // The latest version of each item, and the latest row of its owner.
  private def owned(items: String, owners: String): String =
    s"""WITH latest AS (SELECT item, owner, v FROM (
       |  SELECT *, ROW_NUMBER() OVER (PARTITION BY lower(item) ORDER BY seen DESC, v DESC, STRUCT(*)) AS rn FROM $items
       |) t WHERE rn = 1 AND v <> 'gone'),
       |named AS (SELECT owner, org FROM (
       |  SELECT *, ROW_NUMBER() OVER (PARTITION BY owner ORDER BY seen DESC, STRUCT(*)) AS rn FROM $owners WHERE seen > 0
       |) t WHERE rn = 1)
       |SELECT DISTINCT l.item, l.owner, n.org, l.v FROM latest l LEFT JOIN named n ON l.owner = n.owner""".stripMargin

  private def owners(items: String, owners: String, versions: Int): Unit = {
    sql(s"CREATE TABLE $items (item STRING, owner STRING, v STRING, seen INT) USING DELTA")
    sql(s"CREATE TABLE $owners (owner STRING, org STRING, seen INT) USING DELTA")
    sql(s"""INSERT INTO $items SELECT concat('i', id % 2000), concat('o', id % 200), sha2(CAST(id AS STRING), 256),
           |CAST(id AS INT) FROM range(${2000L * versions})""".stripMargin)
    sql(s"INSERT INTO $owners SELECT concat('o', id), concat('g', id % 20), 1 FROM range(200)")
  }

  private def smallBroadcasts[A](body: => A): A =
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.autoBroadcastJoinThreshold" -> "4096"))(body)

  it("looks for the rows of a lookup's keys only where the lookup shows another value") {
    owners("sought_items", "sought_owners", versions = 20)
    val query = owned("sought_items", "sought_owners")
    sql(s"CREATE MATERIALIZED VIEW sought_view $policy AS $query")
    val version = mvDataVersion("sought_view")
    def unchanged(step: String)(change: String): Unit = {
      sql(change)
      val (steps, read) = smallBroadcasts(refresh("sought_view", query))
      withClue(s"$change read=$read $steps: ") {
        steps.map(_._1) should contain(step)
        scope(steps) shouldBe Some("scope=affected_partitions;changed_keys=0;selected_rows=0")
        read should be < 2000L
      }
      mvDataVersion("sought_view") shouldBe version
    }
    unchanged("window_lookup_versions")("UPDATE sought_owners SET seen = seen + 1")
    unchanged("window_touched_rows_stage")(
      "INSERT INTO sought_owners SELECT owner, org, seen + 1 FROM sought_owners WHERE owner IN ('o1', 'o2', 'o3')"
    )
    sql("UPDATE sought_owners SET seen = seen + 1, org = IF(owner = 'o7', 'moved', org)")
    scope(smallBroadcasts(refresh("sought_view", query))._1) shouldBe Some(
      "scope=affected_partitions;changed_keys=10;selected_rows=10"
    )
  }

  it("equals a recompute over random changes of a lookup and of the rows that read it") {
    owners("drift_items", "drift_owners", versions = 5)
    // The earliest row of an owner too, a second ranking over the lookup.
    val query =
      s"""SELECT o.*, f.org AS first_org FROM (${owned("drift_items", "drift_owners")}) o LEFT JOIN (
         |  SELECT * FROM (
         |    SELECT *, ROW_NUMBER() OVER (PARTITION BY owner ORDER BY seen, STRUCT(*)) AS rn FROM drift_owners
         |  ) t WHERE rn = 1
         |) f ON o.owner = f.owner""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW drift_view $policy AS $query")
    val random       = new Random(832L)
    def pick(n: Int) = random.nextInt(n)
    val modes        = scala.collection.mutable.Set.empty[String]
    (1 to 14).foreach { _ =>
      (0 to pick(3)).foreach { _ =>
        sql(pick(9) match {
          case 0 => s"UPDATE drift_owners SET seen = seen + ${pick(3) - 1}"
          case 1 => s"UPDATE drift_owners SET org = 'g${pick(20)}' WHERE owner = 'o${pick(200)}'"
          case 2 => s"DELETE FROM drift_owners WHERE owner = 'o${pick(200)}'"
          case 3 => s"INSERT INTO drift_owners VALUES ('o${pick(210)}', 'h${pick(3)}', ${pick(4)}), (NULL, 'none', 9)"
          case 4 => "INSERT INTO drift_owners SELECT * FROM drift_owners WHERE hash(owner) % 7 = 0"
          case 5 => s"INSERT INTO drift_items VALUES ('I${pick(2000)}', 'o${pick(210)}', 'new${pick(9)}', 99999)"
          case 6 => s"INSERT INTO drift_items VALUES ('i${pick(2000)}', NULL, 'gone', 99999)"
          case 7 => s"DELETE FROM drift_items WHERE item = 'i${pick(2000)}' AND seen > ${pick(10000)}"
          case _ => s"UPDATE drift_owners SET seen = 0 WHERE owner = 'o${pick(200)}'"
        })
      }
      val outcomes =
        Seq(
          "incremental_executed",
          "no_pending_deltas",
          "noop_fast_exit",
          "cdf_net_zero_skip",
          "runtime_empty_delta_skip"
        )
      modes ++= smallBroadcasts(refresh("drift_view", query, outcomes: _*))._1.map(_._1)
    }
    modes should contain allOf ("window_lookup_versions", "window_touched_rows_stage")
  }

  it("sees a first row change by a column that only STRUCT(*) orders by") {
    sql("CREATE TABLE hidden_rows (owner STRING, link STRING) USING DELTA")
    sql("CREATE TABLE hidden_links (link STRING, units DOUBLE, home STRING, started INT) USING DELTA")
    sql("INSERT INTO hidden_rows SELECT concat('o', id), concat('l', id) FROM range(200)")
    sql("INSERT INTO hidden_links SELECT concat('l', id), 9D, 'A', 1 FROM range(200)")
    sql("INSERT INTO hidden_links VALUES ('l1', 5D, 'B', 1)")
    def first(order: String) =
      s"(SELECT link, home FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY link ORDER BY started $order, STRUCT(*) DESC) rn FROM hidden_links) WHERE rn = 1)"
    val query =
      s"""SELECT r.owner, l.home AS newest, f.home AS oldest FROM hidden_rows r
         |LEFT JOIN ${first("DESC")} l ON r.link = l.link LEFT JOIN ${first("ASC")} f ON r.link = f.link""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW hidden_view $policy AS $query")
    sql("UPDATE hidden_links SET units = 10D WHERE home = 'B'")
    val (steps, _) = refresh("hidden_view", query)
    withClue(s"$steps: ")(steps.exists(_._1 == "window_input_changes_stage") shouldBe true)
    spark.table("hidden_view").where("owner = 'o1'").select("newest").head().getString(0) shouldBe "B"
  }

  it("leaves a single ranking and an unprovable value to the existing trace") {
    sql("CREATE TABLE single_rows (owner STRING, link STRING, started INT) USING DELTA")
    sql("CREATE TABLE single_links (link STRING, units DOUBLE, started INT) USING DELTA")
    sql("INSERT INTO single_rows VALUES ('a', 'x', 1), ('b', 'y', 1)")
    sql("INSERT INTO single_links VALUES ('x', 0.0D, 1), ('y', 1.0D, 1)")
    def latest(order: String) =
      s"(SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY link ORDER BY $order) rn FROM single_links) WHERE rn = 1)"
    val one =
      s"SELECT r.owner, r.started, l.link FROM single_rows r LEFT JOIN ${latest("started DESC")} l ON r.link = l.link"
    val two =
      s"""SELECT r.owner, r.started, l.units, f.units AS first_units FROM single_rows r
         |LEFT JOIN ${latest("started DESC")} l ON r.link = l.link
         |LEFT JOIN ${latest("started ASC")} f ON r.link = f.link""".stripMargin
    Incrementalization.asOlderEngine {
      sql(s"CREATE MATERIALIZED VIEW single_view $policy AS $one")
      sql(s"CREATE MATERIALIZED VIEW double_view $policy AS $two")
    }
    sql("INSERT INTO single_links VALUES ('x', -0.0D, 2)")
    Seq("single_view" -> one, "double_view" -> two).foreach { case (view, query) =>
      val (steps, _) = refresh(view, query)
      withClue(s"$view $steps: ")(steps.exists(_._1 == "window_touched_rows_stage") shouldBe false)
    }
    // Bytes, not SQL equality: the stored zero takes the sign of the new first row.
    spark
      .table("double_view")
      .where("owner = 'a'")
      .selectExpr("CAST(units AS STRING)")
      .head()
      .getString(0) shouldBe "-0.0"
  }
}
