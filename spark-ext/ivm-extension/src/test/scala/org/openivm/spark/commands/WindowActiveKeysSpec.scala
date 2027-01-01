package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.{LeftAnti, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical.{Join, Window}
import org.apache.spark.sql.catalyst.expressions.{And, EqualTo, Expression, UnsafeProjection}
import org.apache.spark.sql.execution.joins.SortMergeJoinExec
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.SparkRefreshRewriter
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.util.UUID

import WindowActiveKeysSpec.Fixture

class WindowActiveKeysSpec extends AnyFunSpec with Matchers {
  private def withSpark(body: SparkSession => Unit): Unit = {
    val warehouse = new File(s"target/test-warehouse-active-keys-${UUID.randomUUID().toString.take(8)}")
    warehouse.mkdirs()
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("WindowActiveKeysSpec")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config("spark.sql.autoBroadcastJoinThreshold", "-1")
      .getOrCreate()
    try body(spark)
    finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }

  it("derives normalized keys from both signed images below compatible nested windows") {
    withSpark { spark =>
      spark.sql("CREATE TABLE wz_inner(raw_key STRING, score INT) USING DELTA")
      spark.sql("CREATE TABLE wz_extra(raw_key STRING, score INT) USING DELTA")
      spark.sql("""CREATE TEMP VIEW openivm_delta_wz_inner AS
        |SELECT * FROM VALUES (' A ', 2, -1), (' B ', 7, 1), ('z', 3, -1)
        |AS staged(raw_key, score, openivm_multiplicity)""".stripMargin)
      spark.sql("""CREATE TEMP VIEW openivm_delta_wz_extra AS
        |SELECT * FROM VALUES (NULL, 6, 1), ('new', 10, 1)
        |AS staged(raw_key, score, openivm_multiplicity)""".stripMargin)
      val query =
        """WITH initial_winners AS (
          |  SELECT raw_key, score FROM (
          |    SELECT raw_key, score, ROW_NUMBER() OVER (PARTITION BY raw_key ORDER BY score DESC) AS rn
          |    FROM wz_inner
          |  ) WHERE rn = 1
          |), candidates AS (
          |  SELECT LOWER(TRIM(raw_key)) AS k, score FROM initial_winners
          |  UNION ALL SELECT LOWER(TRIM(raw_key)) AS k, score FROM wz_extra
          |)
          |SELECT k, score FROM (
          |  SELECT k, score, ROW_NUMBER() OVER (PARTITION BY k ORDER BY score DESC) AS rn FROM candidates
          |) WHERE rn = 1""".stripMargin
      val sources = Seq("default.wz_inner", "default.wz_extra")
      WindowActiveKeys.deriveFromStagedRows(spark, query, sources, "k").get.collect().toSet shouldBe
        Set(Row("a"), Row("b"), Row("z"), Row(null), Row("new"))
      val unkeyed = query.replace("PARTITION BY raw_key", "PARTITION BY score")
      WindowActiveKeys.deriveFromStagedRows(spark, unkeyed, sources, "k") shouldBe None

      val lookup =
        """WITH ranked_lookup AS (
          |  SELECT raw_key, score, ROW_NUMBER() OVER (PARTITION BY raw_key ORDER BY score DESC) AS rn
          |  FROM wz_extra
          |), candidates AS (
          |  SELECT base.raw_key, lookup.score,
          |         ROW_NUMBER() OVER (PARTITION BY base.raw_key ORDER BY base.score DESC) AS rn
          |  FROM wz_inner base
          |  LEFT JOIN (SELECT raw_key, score FROM ranked_lookup WHERE rn = 1) lookup
          |    ON base.raw_key <=> lookup.raw_key
          |)
          |SELECT raw_key AS k, score FROM candidates WHERE rn = 1""".stripMargin
      WindowActiveKeys.deriveFromStagedRows(spark, lookup, sources, "k").get.collect().toSet shouldBe
        Set(Row(" A "), Row(" B "), Row("z"), Row(null), Row("new"))
      val nonKeyJoin = lookup.replace("base.raw_key <=> lookup.raw_key", "base.score <=> lookup.score")
      WindowActiveKeys.deriveFromStagedRows(spark, nonKeyJoin, sources, "k") shouldBe None

      spark.sql("INSERT INTO wz_inner VALUES ('NeW', 1), ('new', 2), ('a', 3)")
      val anti =
        """WITH blockers AS (SELECT DISTINCT LOWER(raw_key) AS lookup_key FROM wz_extra)
          |SELECT raw_key AS k, score FROM (
          |  SELECT raw_key, score, ROW_NUMBER() OVER (PARTITION BY raw_key ORDER BY score DESC) AS rn
          |  FROM wz_inner base
          |  WHERE NOT EXISTS (SELECT 1 FROM blockers WHERE lookup_key = LOWER(base.raw_key))
          |) WHERE rn = 1""".stripMargin
      WindowActiveKeys.deriveFromStagedRows(spark, anti, sources, "k").get.collect().toSet shouldBe
        Set(Row(" A "), Row(" B "), Row("z"), Row("NeW"), Row("new"))
      val inequality = anti.replace("lookup_key = LOWER", "lookup_key > LOWER")
      WindowActiveKeys.deriveFromStagedRows(spark, inequality, sources, "k") shouldBe None
    }
  }

  it("derives changed groups from CDF through nested ranks and a grouped aggregate") {
    withSpark { spark =>
      spark.sql("CREATE TABLE deployments (service STRING, region STRING, version INT) USING DELTA")
      spark.sql("""CREATE TEMP VIEW openivm_delta_deployments AS
        |SELECT * FROM VALUES ('changed', 'a', 2, 1), ('same', 'b', 1, -1), ('same', 'b', 1, 1),
        |  ('removed', 'a', 2, -1), (NULL, 'a', 3, 1)
        |AS staged(service, region, version, openivm_multiplicity)""".stripMargin)
      val query =
        """WITH initial AS (
          |  SELECT *, ROW_NUMBER() OVER (PARTITION BY service, region ORDER BY version DESC) AS rn
          |  FROM deployments
          |), latest AS (SELECT service, region, version FROM initial WHERE rn = 1), seen AS (
          |  SELECT service, version, MAX(version) AS last_seen FROM latest GROUP BY service, version
          |), ranked AS (
          |  SELECT service, version, ROW_NUMBER() OVER (PARTITION BY service ORDER BY last_seen) AS rnk FROM seen
          |)
          |SELECT l.service, l.region, r.rnk FROM latest l LEFT JOIN ranked r
          |ON l.service = r.service AND l.version = r.version""".stripMargin
      val source = "default.deployments"
      def keys(sql: String): Option[DataFrame] =
        WindowActiveKeys.deriveFromStagedRows(spark, sql, Seq(source), "service", Some(source))

      keys(query).get.collect().toSet shouldBe Set(Row("changed"), Row("removed"), Row(null))
      keys(query.replace("PARTITION BY service ORDER BY last_seen", "ORDER BY last_seen")) shouldBe None
      keys(
        query
          .replace("SELECT service, version, MAX(version)", "SELECT MAX(service) AS service, version, MAX(version)")
          .replace("GROUP BY service, version", "GROUP BY version")
      ) shouldBe None
    }
  }

  it("uses both CDF images to derive composite groups through a UNION and stable lookup") {
    withSpark { spark =>
      spark.sql("CREATE TABLE burndown_fact(severity STRING, code INT, opened INT, closed INT) USING DELTA")
      spark.sql("CREATE TABLE burndown_lookup(code INT, owner STRING, note STRING) USING DELTA")
      spark.sql("INSERT INTO burndown_lookup VALUES (1, 'old', 'a'), (1, 'secondary', 'b'), (2, 'new', 'x')")
      spark.sql("""CREATE TEMP VIEW openivm_delta_burndown_fact AS
        |SELECT * FROM VALUES ('crit', 1, 1, 2, -1), ('crit', 2, 1, 3, 1), ('warn', 3, 1, NULL, 1)
        |AS staged(severity, code, opened, closed, openivm_multiplicity)""".stripMargin)
      val query =
        """WITH changes AS (
          |  SELECT severity, owner, opened AS day, 1 AS weight
          |  FROM burndown_fact LEFT JOIN burndown_lookup USING (code)
          |  UNION ALL
          |  SELECT severity, owner, closed AS day, -1 AS weight
          |  FROM burndown_fact LEFT JOIN burndown_lookup USING (code)
          |  WHERE closed IS NOT NULL
          |), totals AS (
          |  SELECT severity, owner, day, SUM(weight) AS total FROM changes GROUP BY severity, owner, day
          |)
          |SELECT severity, owner, day, SUM(total) OVER (PARTITION BY severity, owner ORDER BY day) AS running
          |FROM totals""".stripMargin
      val fact   = "default.burndown_fact"
      val lookup = "default.burndown_lookup"
      def keys(sql: String, changed: String*): Option[DataFrame] =
        WindowActiveKeys.keysFromChangedWindowInput(
          spark,
          sql,
          Seq(fact, lookup),
          changed.toSet,
          Seq("severity", "owner"),
          Set(lookup)
        )

      keys(query, fact).get.collect().toSet shouldBe
        Set(Row("crit", "old"), Row("crit", "secondary"), Row("crit", "new"), Row("warn", null))
      keys(query, lookup) shouldBe None
      spark.sql("""CREATE OR REPLACE TEMP VIEW openivm_delta_burndown_lookup AS
        |SELECT * FROM VALUES (1, 'old', 'previous', -1), (1, 'old', 'new note', 1)
        |AS staged(code, owner, note, openivm_multiplicity)""".stripMargin)
      keys(query, fact, lookup).get.collect().toSet shouldBe keys(query, fact).get.collect().toSet
      WindowActiveKeys.keysFromChangedWindowInput(
        spark,
        query,
        Seq(fact, lookup),
        Set(fact, lookup),
        Seq("severity", "owner")
      ) shouldBe None
      spark.sql("""CREATE OR REPLACE TEMP VIEW openivm_delta_burndown_lookup AS
        |SELECT * FROM VALUES (1, 'old', 'previous', -1), (1, 'changed owner', 'new note', 1)
        |AS staged(code, owner, note, openivm_multiplicity)""".stripMargin)
      keys(query, fact, lookup) shouldBe None
      keys(query.replace("PARTITION BY severity, owner ORDER BY", "ORDER BY"), fact) shouldBe None
      keys(
        query.replace(
          "SELECT severity, owner, day, SUM(total) OVER",
          "SELECT severity, owner, day, current_user() AS reader, SUM(total) OVER"
        ),
        fact
      ) shouldBe None
      keys(
        query
          .replace("SELECT severity, owner, day, SUM(weight)", "SELECT severity, MAX(owner) AS owner, day, SUM(weight)")
          .replace("GROUP BY severity, owner, day", "GROUP BY severity, day"),
        fact
      ) shouldBe None
    }
  }

  private def multiset(df: DataFrame): Map[Row, Int] =
    df.collect().toSeq.groupBy(identity).map { case (row, rows) => row -> rows.size }

  private def deletionVectorFiles(spark: SparkSession, table: String): Long =
    DeltaLog.forTable(spark, TableIdentifier(table)).update().allFiles.where("deletionVector IS NOT NULL").count()

  private def fixture(spark: SparkSession): Fixture = {
    val s = UUID.randomUUID().toString.replace("-", "").take(8)
    val f = Fixture(s"cand_$s", s"ei_$s", s"dim_$s", s"lk_$s", s"target_$s")
    spark.sql(s"CREATE TABLE ${f.cand} (d INT, k INT, ts INT, a INT) USING DELTA")
    spark.sql(s"CREATE TABLE ${f.ei} (k INT, hh INT, mode STRING) USING DELTA")
    spark.sql(s"CREATE TABLE ${f.dim} (hh INT, name STRING) USING DELTA")
    spark.sql(s"CREATE TABLE ${f.lookup} (a INT, flag STRING) USING DELTA")
    spark.sql(s"""INSERT INTO ${f.cand} VALUES
                 |  (1, 10, 5, 100), (1, 10, 7, 101), (1, 11, 3, 102), (2, 10, 1, 103),
                 |  (2, 12, NULL, 104), (3, NULL, 4, 105), (3, 11, 9, 106), (3, 11, 9, 107)""".stripMargin)
    spark.sql(s"INSERT INTO ${f.ei} VALUES (10, 1, 'observed'), (11, NULL, 'reported'), (12, 2, 'observed')")
    spark.sql(s"INSERT INTO ${f.dim} VALUES (1, 'one'), (2, 'two'), (-1, 'none')")
    spark.sql(s"INSERT INTO ${f.lookup} VALUES (101, 'x'), (104, 'y'), (107, 'z')")
    spark.sql(s"CREATE TABLE ${f.target} USING DELTA AS ${f.query}")
    f
  }

  /** Signed-delta stand-in: rows removed and rows added since `before`, in both images. */
  private def registerDelta(spark: SparkSession, table: String, before: DataFrame): Unit = {
    val after = spark.table(table)
    before.exceptAll(after).unionByName(after.exceptAll(before)).createOrReplaceTempView(s"openivm_delta_$table")
  }

  private def keys(spark: SparkSession, plan: WindowActiveKeys.Plan): DataFrame =
    WindowActiveKeys.keysFrame(spark, plan, s => s"openivm_delta_$s", Set.empty, "openivm_multiplicity", "openivm_ts")

  /** Replace only the keys whose recomputed rows differ, exactly as the refresh does. */
  private def maintain(spark: SparkSession, f: Fixture, changed: Seq[String]): (Long, Map[Row, Int]) = {
    val plan = WindowActiveKeys.plan(spark, f.query, f.sources, changed).fold(r => fail(r), identity)
    keys(spark, plan).createOrReplaceTempView("keys")
    spark.sql(s"CREATE OR REPLACE TEMPORARY VIEW openivm_new_v AS ${f.query}")
    val (recomputed, underWindow) = WindowActiveKeys.scoped(spark, "openivm_new_v", "keys", plan.keys, broadcast = true)
    underWindow shouldBe true
    val stored = spark.sql(WindowActiveKeys.semiJoinSql(f.target, "keys", plan.keys, broadcast = true))
    WindowActiveKeys.comparable(stored.schema, plan.keys) shouldBe true
    val changedKeys = WindowActiveKeys.changedKeys(recomputed, stored, plan.keys).cache()
    changedKeys.createOrReplaceTempView("changed_keys")
    val count = changedKeys.count()
    val kept = spark.sql(
      s"SELECT t.* FROM ${f.target} t LEFT ANTI JOIN changed_keys c ON " +
        plan.keys.map(k => s"t.`$k` <=> c.`$k`").mkString(" AND ")
    )
    val replaced = spark.sql(WindowActiveKeys.semiJoinSql("openivm_new_v", "changed_keys", plan.keys, broadcast = true))
    (count, multiset(kept.unionByName(replaced)))
  }

  it("keys a lookup-joined rank-one window by the columns each changed source reaches") {
    withSpark { spark =>
      val f                      = fixture(spark)
      def plan(changed: String*) = WindowActiveKeys.plan(spark, f.query, f.sources, changed)
      plan(f.cand).map(_.keys) shouldBe Right(Seq("d", "k"))
      plan(f.cand).toOption.get.arms shouldBe Seq(WindowActiveKeys.Arm(f.cand, Seq("d" -> "d", "k" -> "k")))
      plan(f.ei).map(_.keys) shouldBe Right(Seq("k"))
      plan(f.cand, f.ei).map(_.keys) shouldBe Right(Seq("k"))
      // The dimension joins on a COALESCE of a lookup column and the left lookup on a
      // non-key column: neither bounds the affected window partitions.
      plan(f.dim) shouldBe Left(s"unkeyed_source:${f.dim}")
      plan(f.lookup) shouldBe Left(s"unkeyed_source:${f.lookup}")
    }
  }

  it("rejects global, derived-key, nullable-key and aggregated windows") {
    withSpark { spark =>
      val f                   = fixture(spark)
      def reason(sql: String) = WindowActiveKeys.plan(spark, sql, f.sources, Seq(f.cand)).left.toOption
      reason(s"SELECT d, ROW_NUMBER() OVER (ORDER BY d, k) AS pk FROM ${f.cand}") shouldBe Some("global_window")
      reason(s"SELECT d, ROW_NUMBER() OVER (PARTITION BY d + 1 ORDER BY k) AS rn FROM ${f.cand}") shouldBe
        Some("partition_key_not_projected:_w0")
      reason(
        s"SELECT k, ROW_NUMBER() OVER (PARTITION BY d ORDER BY k) AS rn FROM ${f.cand}"
      ) shouldBe Some("partition_key_not_projected:d")
      reason(
        s"""SELECT c.d, e.hh, ROW_NUMBER() OVER (PARTITION BY e.hh ORDER BY c.d) AS rn
           |FROM ${f.cand} c LEFT JOIN ${f.ei} e ON c.k = e.k""".stripMargin
      ) shouldBe Some("nullable_partition_key")
      reason(
        s"SELECT d, k, ROW_NUMBER() OVER (PARTITION BY d ORDER BY k) AS rn FROM (SELECT d, k FROM ${f.cand} GROUP BY d, k)"
      ) shouldBe Some("operator:Aggregate")
    }
  }

  it("keys a window over a UNION ALL of source-lookup joins on the shared key") {
    withSpark { spark =>
      val f = fixture(spark)
      val sql =
        s"""SELECT k, a FROM (
           |  SELECT k, a, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) AS rn FROM (
           |    SELECT c.k, c.a, c.ts FROM ${f.cand} c INNER JOIN ${f.ei} e ON c.k = e.k WHERE e.mode = 'observed'
           |    UNION ALL
           |    SELECT c.k, c.a, c.d AS ts FROM ${f.cand} c INNER JOIN ${f.ei} e ON c.k = e.k WHERE e.mode = 'reported'
           |  ) u
           |) r WHERE rn = 1""".stripMargin
      val plan = WindowActiveKeys.plan(spark, sql, f.sources, Seq(f.cand, f.ei)).toOption.get
      plan.keys shouldBe Seq("k")
      plan.arms.map(_.source).toSet shouldBe Set(f.cand, f.ei)
    }
  }

  it("keeps key equalities local to each UNION ALL arm") {
    withSpark { spark =>
      spark.sql("CREATE TABLE wak_equal(k INT, score INT) USING DELTA")
      spark.sql("CREATE TABLE wak_independent(x INT, y INT, score INT) USING DELTA")
      val sources = Seq("wak_equal", "wak_independent")
      def query(partition: String): String =
        s"""SELECT a, b, score, ROW_NUMBER() OVER (PARTITION BY $partition ORDER BY score) AS rn
           |FROM (SELECT k AS a, k AS b, score FROM wak_equal
           |      UNION ALL SELECT x AS a, y AS b, score FROM wak_independent) AS inputs""".stripMargin

      val composite = WindowActiveKeys.plan(spark, query("a, b"), sources, sources).toOption.get
      composite.arms.toSet shouldBe Set(
        WindowActiveKeys.Arm("wak_equal", Seq("k" -> "a", "k" -> "b")),
        WindowActiveKeys.Arm("wak_independent", Seq("x" -> "a", "y" -> "b"))
      )
      val single = WindowActiveKeys.plan(spark, query("b"), sources, Seq("wak_independent")).toOption.get
      single.arms shouldBe Seq(WindowActiveKeys.Arm("wak_independent", Seq("y" -> "b")))
    }
  }

  it("pushes the key semi join below the window to the changed source scan") {
    withSpark { spark =>
      val f    = fixture(spark)
      val plan = WindowActiveKeys.plan(spark, f.query, f.sources, Seq(f.cand)).toOption.get
      spark.table(f.cand).select("d", "k").limit(2).createOrReplaceTempView("keys")
      spark.sql(s"CREATE OR REPLACE TEMPORARY VIEW openivm_new_v AS ${f.query}")
      // A semi join on the output stops at the `rn = 1` filter above the window.
      val outer = spark.sql(WindowActiveKeys.semiJoinSql("openivm_new_v", "keys", plan.keys, broadcast = true))
      def semiUnderWindow(df: DataFrame): Boolean =
        df.queryExecution.optimizedPlan
          .collectFirst { case w: Window => w }
          .exists(_.collectFirst { case j: Join if j.joinType == LeftSemi => j }.nonEmpty)
      semiUnderWindow(outer) shouldBe false
      val (scoped, underWindow) = WindowActiveKeys.scoped(spark, "openivm_new_v", "keys", plan.keys, broadcast = true)
      underWindow shouldBe true
      semiUnderWindow(scoped) shouldBe true
      multiset(scoped) shouldBe multiset(outer)
    }
  }

  it("matches a full recompute after inserts, deletes, updates and lookup changes") {
    withSpark { spark =>
      val f          = fixture(spark)
      val candBefore = spark.table(f.cand).localCheckpoint()
      val eiBefore   = spark.table(f.ei).localCheckpoint()
      // New winner for (1, 10); delete (1, 11) entirely; update a tie-breaker; a NULL key;
      // a lookup row moves key 12 to another household and key 11 is removed.
      spark.sql(s"INSERT INTO ${f.cand} VALUES (1, 10, 8, 200), (4, NULL, 1, 201), (2, 12, 0, 202)")
      spark.sql(s"DELETE FROM ${f.cand} WHERE d = 1 AND k = 11")
      spark.sql(s"UPDATE ${f.cand} SET ts = 10 WHERE a = 106")
      spark.sql(s"UPDATE ${f.ei} SET hh = 1 WHERE k = 12")
      spark.sql(s"DELETE FROM ${f.ei} WHERE k = 11")
      registerDelta(spark, f.cand, candBefore)
      registerDelta(spark, f.ei, eiBefore)
      val (changed, maintained) = maintain(spark, f, Seq(f.cand, f.ei))
      changed should be > 0L
      maintained shouldBe multiset(spark.sql(f.query))
    }
  }

  it("keys a NOT EXISTS-filtered window when only the window source changes") {
    withSpark { spark =>
      val f = fixture(spark)
      // Same shape as Fabric-DS int_engagement_observation_latest.
      val query =
        s"""SELECT k, a FROM (
           |  SELECT k AS k, a, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC, a DESC) AS rn FROM ${f.cand}
           |) silver
           |WHERE rn = 1 AND NOT EXISTS (SELECT 1 FROM ${f.ei} gold WHERE silver.k = gold.k AND gold.mode = 'x')""".stripMargin
      def plan(changed: String*) = WindowActiveKeys.plan(spark, query, f.sources, changed)
      plan(f.cand).map(_.keys) shouldBe Right(Seq("k"))
      // The subquery reads a changed source, so the filter is no longer the same predicate.
      plan(f.cand, f.ei) shouldBe Left("subquery_expression")
      plan(f.ei) shouldBe Left("subquery_expression")
      WindowActiveKeys.plan(
        spark,
        s"SELECT k, a, (SELECT MAX(hh) FROM ${f.ei}) AS m, ROW_NUMBER() OVER (PARTITION BY k ORDER BY a) AS rn FROM ${f.cand}",
        f.sources,
        Seq(f.cand)
      ) shouldBe Left("subquery_expression")

      spark.sql(s"UPDATE ${f.ei} SET mode = 'x' WHERE k = 11")
      spark.sql(s"CREATE OR REPLACE TABLE ${f.target} USING DELTA AS $query")
      val candBefore = spark.table(f.cand).localCheckpoint()
      spark.sql(s"INSERT INTO ${f.cand} VALUES (1, 10, 8, 200), (4, NULL, 1, 201), (2, 11, 50, 202), (9, 13, 1, 203)")
      spark.sql(s"DELETE FROM ${f.cand} WHERE a = 104")
      registerDelta(spark, f.cand, candBefore)
      val keyed = plan(f.cand).toOption.get
      keys(spark, keyed).createOrReplaceTempView("keys")
      // The native program: the NOT EXISTS as an ANTI JOIN against a DISTINCT, null-safe.
      spark.sql(
        s"""CREATE OR REPLACE TEMPORARY VIEW openivm_new_v AS
                   |WITH ranked AS (
                   |  SELECT k, a, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC, a DESC) AS rn FROM ${f.cand}
                   |), blockers AS (SELECT DISTINCT 1 AS one, k AS gk FROM ${f.ei} WHERE mode = 'x' AND k IS NOT NULL)
                   |SELECT k, a FROM (SELECT * FROM ranked WHERE rn = 1) r ANTI JOIN blockers ON r.k <=> blockers.gk""".stripMargin
      )
      val (scoped, underWindow) = WindowActiveKeys.scoped(spark, "openivm_new_v", "keys", keyed.keys, broadcast = true)
      underWindow shouldBe true
      // The lookup side of the anti join is restricted to the keys as well.
      scoped.queryExecution.optimizedPlan.collect {
        case j: Join if j.joinType == LeftAnti => j.right.collectFirst { case s: Join if s.joinType == LeftSemi => s }
      }.flatten should have size 1
      multiset(scoped) shouldBe
        multiset(spark.sql(WindowActiveKeys.semiJoinSql("openivm_new_v", "keys", keyed.keys, broadcast = true)))
      val stored  = spark.sql(WindowActiveKeys.semiJoinSql(f.target, "keys", keyed.keys, broadcast = true))
      val changed = WindowActiveKeys.changedKeys(scoped, stored, keyed.keys).cache()
      changed.createOrReplaceTempView("changed_keys")
      // k=10 and k=12 change and k=13 is new; k=11's new winner is blocked; k=NULL keeps its winner.
      changed.collect().toSet shouldBe Set(Row(10), Row(12), Row(13))
      val kept = spark.sql(s"SELECT t.* FROM ${f.target} t LEFT ANTI JOIN changed_keys c ON t.k <=> c.k")
      val replaced =
        spark.sql(WindowActiveKeys.semiJoinSql("openivm_new_v", "changed_keys", keyed.keys, broadcast = true))
      multiset(kept.unionByName(replaced)) shouldBe multiset(spark.sql(query))
    }
  }

  it("finds no changed key when appended copies tie with stored winners") {
    withSpark { spark =>
      val f          = fixture(spark)
      val candBefore = spark.table(f.cand).localCheckpoint()
      // Fabric-DS batches insert copies of existing rows; the winners do not change.
      spark.sql(s"INSERT INTO ${f.cand} SELECT * FROM ${f.cand} WHERE a IN (101, 104, 107)")
      registerDelta(spark, f.cand, candBefore)
      val (changed, maintained) = maintain(spark, f, Seq(f.cand))
      changed shouldBe 0L
      maintained shouldBe multiset(spark.sql(f.query))
      multiset(spark.table(f.target)) shouldBe multiset(spark.sql(f.query))
    }
  }

  it("replaces only changed partition tuples through REPLACE WHERE and MERGE") {
    Seq(true, false).foreach { literal =>
      withSpark { spark =>
        val f          = fixture(spark)
        val candBefore = spark.table(f.cand).localCheckpoint()
        spark.sql(s"INSERT INTO ${f.cand} VALUES (1, 10, 8, 200), (3, NULL, 9, 201), (5, 12, 1, 202)")
        spark.sql(s"DELETE FROM ${f.cand} WHERE a IN (102, 103)")
        spark.sql(s"UPDATE ${f.cand} SET ts = 10 WHERE a = 106")
        registerDelta(spark, f.cand, candBefore)
        val plan = WindowActiveKeys.plan(spark, f.query, f.sources, Seq(f.cand)).toOption.get
        plan.keys shouldBe Seq("d", "k")
        keys(spark, plan).createOrReplaceTempView("keys")
        spark.sql(s"CREATE OR REPLACE TEMPORARY VIEW openivm_new_v AS ${f.query}")
        val (recomputed, _) = WindowActiveKeys.scoped(spark, "openivm_new_v", "keys", plan.keys, broadcast = true)
        recomputed.cache().createOrReplaceTempView("scoped")
        val stored  = spark.sql(WindowActiveKeys.semiJoinSql(f.target, "keys", plan.keys, broadcast = true))
        val changed = WindowActiveKeys.changedKeys(spark.table("scoped"), stored, plan.keys).cache()
        changed.createOrReplaceTempView("changed_keys")
        changed.count() shouldBe 5L // (1,10) (1,11) (2,10) (3,11) (5,12); (3,NULL) keeps its winner
        val replacement = WindowActiveKeys.semiJoinSql("scoped", "changed_keys", plan.keys, broadcast = true)
        val before      = spark.sql(s"DESCRIBE HISTORY ${f.target}").count()
        if (literal) {
          val predicate = WindowActiveKeys.literalPredicate(changed, plan.keys, 100, 1 << 20).get
          spark.sql(s"INSERT INTO ${f.target} REPLACE WHERE $predicate $replacement")
        } else
          spark.sql(
            WindowActiveKeys
              .keyedReplaceMerge(
                f.target,
                spark.table(f.target).schema,
                changed.schema,
                replacement,
                "changed_keys",
                plan.keys
              )
          )
        spark.sql(s"DESCRIBE HISTORY ${f.target}").count() shouldBe before + 1
        multiset(spark.table(f.target)) shouldBe multiset(spark.sql(f.query))
      }
    }
  }

  it("joins the MERGE's source to its target on keys of one type when a changed key cannot be NULL") {
    withSpark { spark =>
      // A stored column can be NULL. A staged key keeps its expression's nullability, and an array's type records
      // whether its elements can be NULL. Spark 3.5's semi-join runtime filter fails the statement when the two keys
      // of an equality differ in type, however slightly.
      spark.sql("SELECT * FROM VALUES ('A', 1), ('B', 2), (NULL, 3) AS t(name, id)").createOrReplaceTempView("wk_named")
      val rows = spark.sql("SELECT UPPER(COALESCE(n, 'A')) AS name, id FROM VALUES ('a', 1) AS t(n, id)")
      rows.schema("name").nullable shouldBe false
      rows.createOrReplaceTempView("wk_named_rows")
      val merge = WindowActiveKeys.keyedReplaceMerge(
        "wk_named",
        spark.table("wk_named").schema,
        rows.schema,
        "SELECT * FROM wk_named_rows",
        "wk_named_rows",
        Seq("name", "id")
      )
      val source = merge.substring(merge.indexOf("USING (") + 7, merge.indexOf(") AS d\nON"))
      val on     = merge.substring(merge.indexOf("\nON ") + 4, merge.indexOf("\nWHEN MATCHED"))
      val joined = spark.sql(s"SELECT * FROM wk_named v JOIN ($source) d ON $on").queryExecution.optimizedPlan
      def conjuncts(e: Expression): Seq[Expression] = e match {
        case And(left, right) => conjuncts(left) ++ conjuncts(right)
        case other            => Seq(other)
      }
      val equalities = joined.collectFirst { case join: Join => join }.get.condition.toSeq.flatMap(conjuncts).collect {
        case EqualTo(left, right) => left.dataType -> right.dataType
      }
      equalities should not be empty
      equalities.foreach { case (left, right) => left shouldBe right }
    }
  }

  it("bounds physical MERGE join candidates for a hot owner, including a NULL owner") {
    withSpark { spark =>
      spark.conf.set("spark.sql.adaptive.enabled", "false")
      val stored = spark.sql("SELECT IF(id < 256, 'hot', NULL) AS owner, id AS resource FROM range(512)")
      stored.createOrReplaceTempView("wk_stored")
      val keys = stored.select("owner").distinct()
      keys.createOrReplaceTempView("wk_changed")
      val merge = WindowActiveKeys.keyedReplaceMerge(
        "wk_stored",
        stored.schema,
        keys.schema,
        "SELECT owner, resource + 1 AS resource FROM wk_stored",
        "wk_changed",
        Seq("owner")
      )
      // Model Delta's low-shuffle rewrite: it materializes USING, then left-joins it to the touched target files.
      val source = merge.substring(merge.indexOf("USING (") + 7, merge.indexOf(") AS d\nON"))
      spark.sql(source).localCheckpoint().createOrReplaceTempView("wk_source")
      val on       = merge.substring(merge.indexOf("\nON ") + 4, merge.indexOf("\nWHEN MATCHED"))
      val joined   = spark.sql(s"SELECT * FROM wk_source d LEFT JOIN wk_stored v ON $on")
      val physical = joined.queryExecution.executedPlan.collectFirst { case join: SortMergeJoinExec => join }.get
      def frequencies(left: Boolean) = {
        val (child, expressions) =
          if (left) (physical.left, physical.leftKeys) else (physical.right, physical.rightKeys)
        val project = UnsafeProjection.create(expressions, child.output)
        child.executeCollect().groupBy(row => project(row).copy()).map { case (key, rows) => key -> rows.length.toLong }
      }
      val targets    = frequencies(left = false)
      val candidates = frequencies(left = true).iterator.map { case (key, n) => n * targets.getOrElse(key, 0L) }.sum
      candidates shouldBe 512L // Only the two delete markers should reach the stored rows.
      joined.count() shouldBe 1024L
    }
  }

  it("sends an all-NULL key marker through deletion vectors only when a stored row's keys are all NULL") {
    withSpark { spark =>
      Seq(None, Some("v.k = 1 OR v.k IS NULL")).zipWithIndex.foreach { case (among, index) =>
        val target = s"nk_view_$index"
        spark.sql(
          s"CREATE TABLE $target (k INT, s STRING, v INT) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors' = true)"
        )
        spark.sql(s"INSERT INTO $target VALUES (1, 'a', 10), (2, 'b', 20), (NULL, 'p', 30)")
        val keys = spark.sql("SELECT * FROM VALUES (1, 'a'), (NULL, 'p'), (NULL, NULL) AS t(k, s)")
        def replace(values: String, expected: String): Unit = {
          val rows = spark.sql(s"SELECT * FROM VALUES $values AS t(k, s, v)")
          WindowActiveKeys.replaceKeys(target, keys, rows, among = among)
          val actual = spark.table(target)
          val wanted = spark.sql(s"SELECT * FROM VALUES $expected AS t(k, s, v)")
          actual.exceptAll(wanted).count() shouldBe 0L
          wanted.exceptAll(actual).count() shouldBe 0L
        }
        replace(
          "(1, 'a', 11), (NULL, NULL, 40), (NULL, NULL, 40)",
          "(2, 'b', 20), (1, 'a', 11), (NULL, NULL, 40), (NULL, NULL, 40)"
        )
        deletionVectorFiles(spark, target) should be > 0L
        replace("(1, 'a', 12), (NULL, NULL, 41)", "(2, 'b', 20), (1, 'a', 12), (NULL, NULL, 41)")
        replace("(1, 'a', 13)", "(2, 'b', 20), (1, 'a', 13)")
      }
    }
  }

  it("fuses a keyed replacement whose delete source holds an all-NULL key no stored row has") {
    withSpark { spark =>
      spark.sql(
        "CREATE TABLE nf_view (id INT, k STRING) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors' = true)"
      )
      spark.sql("INSERT INTO nf_view VALUES (1, 'a'), (2, 'b')")
      spark.sql("CREATE TEMP VIEW nf_affected AS SELECT * FROM VALUES ('a'), (CAST(NULL AS STRING)) AS t(k)")
      spark.sql("CREATE TEMP VIEW nf_new AS SELECT * FROM VALUES (3, 'a') AS t(id, k)")
      val fused = SparkRefreshRewriter
        .fuseKeyedReplacement(
          "MERGE INTO nf_view AS v\nUSING nf_affected AS d\nON d.k <=> v.k\nWHEN MATCHED THEN DELETE",
          "INSERT INTO nf_view\nSELECT * FROM nf_new",
          Seq("nf_view"),
          Seq("id", "k"),
          spark.sessionState.conf.resolver
        )
        .getOrElse(fail("the keyed replacement was not fused"))
      fused.nullMarkers shouldBe None
      spark.sql(fused.sql).collect()
      multiset(spark.table("nf_view")) shouldBe multiset(
        spark.sql("SELECT * FROM VALUES (2, 'b'), (3, 'a') AS t(id, k)")
      )
      deletionVectorFiles(spark, "nf_view") should be > 0L
    }
  }

  it("takes keys only from signed delta rows that do not cancel") {
    withSpark { spark =>
      val f     = fixture(spark)
      val keyed = WindowActiveKeys.plan(spark, f.query, f.sources, Seq(f.ei)).toOption.get
      // A whole-row rewrite of k=10 cancels; k=12 changes; k=11 differs only in -0.0 vs 0.0.
      spark
        .sql(
          """SELECT * FROM VALUES
            |  (10, 1, 'observed', 0.0D, -1), (10, 1, 'observed', 0.0D, 1),
            |  (12, 2, 'observed', 0.0D, -1), (12, 1, 'observed', 0.0D, 1),
            |  (11, 3, 'reported', 0.0D, -1), (11, 3, 'reported', -0.0D, 1)
            |AS t(k, hh, mode, w, openivm_multiplicity)""".stripMargin
        )
        .createOrReplaceTempView(s"openivm_delta_${f.ei}")
      def keysOf(net: Set[String]) =
        WindowActiveKeys
          .keysFrame(spark, keyed, s => s"openivm_delta_$s", net, "openivm_multiplicity", "openivm_ts")
          .collect()
          .map(_.getInt(0))
          .toSet
      keysOf(Set(f.ei)) shouldBe Set(11, 12)
      keysOf(Set.empty) shouldBe Set(10, 11, 12)
    }
  }

  it("renders tuple predicates with NULL keys and bounds their size") {
    withSpark { spark =>
      import spark.implicits._
      val keys = Seq((Some(1), Some("a")), (None, Some("b")), (Some(2), None)).toDF("d", "s")
      WindowActiveKeys.literalPredicate(keys, Seq("d", "s"), 10, 1 << 20) shouldBe Some(
        "(`d` = 1 AND `s` = 'a') OR (`d` = 2 AND `s` IS NULL) OR (`d` IS NULL AND `s` = 'b')"
      )
      WindowActiveKeys.literalPredicate(keys, Seq("d", "s"), 2, 1 << 20) shouldBe None
      WindowActiveKeys.literalPredicate(keys.limit(0), Seq("d", "s"), 2, 1 << 20) shouldBe Some("false")
    }
  }

  it("derives keys from every changed source of a ranked UNION ALL with a literal arm") {
    withSpark { spark =>
      spark.sql("CREATE TABLE wu_profile(account_id STRING, effective_start INT, offer STRING) USING DELTA")
      spark.sql("CREATE TABLE wu_registry(registry_key STRING, account_id STRING) USING DELTA")
      spark.sql("""CREATE TEMP VIEW openivm_delta_wu_profile AS
        |SELECT * FROM VALUES ('a', 1, 'old', -1), ('a', 2, 'new', 1), ('b', 5, 'x', 1)
        |AS staged(account_id, effective_start, offer, openivm_multiplicity)""".stripMargin)
      spark.sql("""CREATE TEMP VIEW openivm_delta_wu_registry AS
        |SELECT * FROM VALUES ('r1', 'c', 1), ('r2', NULL, 1), ('r3', 'b', -1)
        |AS staged(registry_key, account_id, openivm_multiplicity)""".stripMargin)
      // IVM-DS int_account: latest profile, registry-only accounts and a default row, ranked by source.
      val query =
        """WITH cust AS (
          |  SELECT account_id, offer, 1 AS src_priority FROM (
          |    SELECT account_id, offer,
          |      ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY effective_start DESC) AS rn
          |    FROM wu_profile
          |  ) WHERE rn = 1
          |), arm AS (
          |  SELECT DISTINCT account_id, TRY_CAST(NULL AS STRING) AS offer, 2 AS src_priority
          |  FROM wu_registry WHERE account_id IS NOT NULL
          |), default_row AS (
          |  SELECT '00000000' AS account_id, TRY_CAST(NULL AS STRING) AS offer, 3 AS src_priority
          |), picked AS (
          |  SELECT account_id, offer,
          |    ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY src_priority) AS rn
          |  FROM (SELECT * FROM cust UNION ALL SELECT * FROM arm UNION ALL SELECT * FROM default_row)
          |)
          |SELECT account_id, COALESCE(offer, 'Unknown') AS offer FROM picked WHERE rn = 1""".stripMargin
      val sources = Seq("default.wu_profile", "default.wu_registry")
      WindowActiveKeys.deriveFromStagedRows(spark, query, sources, "account_id").get.collect().toSet shouldBe
        Set(Row("a"), Row("b"), Row("c"), Row(null))
      // A literal arm that reads a source is no longer fixed.
      val scalar = query.replace("'00000000' AS account_id", "(SELECT MAX(account_id) FROM wu_registry) AS account_id")
      WindowActiveKeys.deriveFromStagedRows(spark, scalar, sources, "account_id") shouldBe None
      val unkeyed = query.replace("PARTITION BY account_id ORDER BY src_priority", "ORDER BY src_priority")
      WindowActiveKeys.deriveFromStagedRows(spark, unkeyed, sources, "account_id") shouldBe None
    }
  }

  it("lets every read of a pinned CTE temp view use its cache") {
    withSpark { spark =>
      spark.sql("CREATE TABLE wp_rows(k STRING, v INT) USING DELTA")
      spark.sql("INSERT INTO wp_rows VALUES ('a', 1), ('b', 2)")
      def cached(view: String): Boolean =
        spark
          .sql(s"SELECT k FROM $view")
          .queryExecution
          .withCachedData
          .collectFirst { case _: org.apache.spark.sql.execution.columnar.InMemoryRelation =>
            true
          }
          .isDefined
      val body = "WITH c AS (SELECT k FROM wp_rows) SELECT k FROM c EXCEPT ALL SELECT k FROM c WHERE k = 'b'"
      spark.sql(s"CREATE OR REPLACE TEMPORARY VIEW wp_sql AS $body")
      spark.sql("CACHE TABLE wp_sql")
      // Spark gives each analysis of the CTE fresh ids, so a SQL view never meets its cache.
      cached("wp_sql") shouldBe false
      spark.sql("UNCACHE TABLE wp_sql")

      spark.sql(s"CREATE OR REPLACE TEMPORARY VIEW wp_pinned AS $body")
      MvCommandHelper.pinTempViewPlan(spark, "wp_pinned")
      spark.sql("CACHE TABLE wp_pinned")
      cached("wp_pinned") shouldBe true
      spark.sql(
        "CREATE OR REPLACE TEMPORARY VIEW wp_reader AS SELECT * FROM wp_rows r " +
          "WHERE EXISTS (SELECT 1 FROM wp_pinned p WHERE p.k <=> r.k)"
      )
      spark.sql("SELECT * FROM wp_reader").queryExecution.withCachedData.collectWithSubqueries {
        case _: org.apache.spark.sql.execution.columnar.InMemoryRelation => true
      } should not be empty
      spark.table("wp_pinned").collect().toSet shouldBe Set(Row("a"))
    }
  }
}

object WindowActiveKeysSpec {
  final case class Fixture(cand: String, ei: String, dim: String, lookup: String, target: String) {
    val sources: Seq[String] = Seq(cand, ei, dim, lookup)
    // Same shape as Fabric-DS int_hist_active_*: a two-key rank-one window joined to
    // an inner lookup on one key, a dimension behind that lookup and a left lookup on
    // a non-key column.
    val query: String =
      s"""SELECT lis.d, lis.k, lis.a, COALESCE(dim.name, 'unknown') AS name, ei.mode, l.flag
         |FROM (
         |  SELECT d, k, a FROM (
         |    SELECT c.d, c.k, c.a,
         |           ROW_NUMBER() OVER (PARTITION BY c.d, c.k ORDER BY COALESCE(c.ts, 0) DESC, c.a DESC) AS rn
         |    FROM $cand AS c
         |  ) ranked WHERE rn = 1
         |) AS lis
         |INNER JOIN $ei AS ei ON lis.k = ei.k
         |LEFT JOIN $dim AS dim ON COALESCE(ei.hh, -1) = dim.hh
         |LEFT JOIN $lookup AS l ON lis.a = l.a""".stripMargin
  }
}
