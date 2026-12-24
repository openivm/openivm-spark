package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A change feed turned off, or off and on again, on an ordinary view's own Delta table (#314). Neither interval is
  * proven maintenance, so AUTO recomputes the view once and STRICT refuses with the in-place rebuild that recovers it.
  */
class TargetChangeFeedToggleSpec extends IvmParitySpecBase("target-cdf-toggle") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val hash    = "0123456789abcdef0123456789abcdef"
  private val rebuilt = "full_refresh_executed" -> "state_lag"

  private val queries: Map[String, (String, String) => String] = Map(
    "agg"  -> ((s, _) => s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM $s GROUP BY g"),
    "scal" -> ((s, _) => s"SELECT COUNT(*) AS n, SUM(v) AS s, MAX(v) AS m FROM $s"),
    "hav"  -> ((s, _) => s"SELECT g, SUM(v) AS s FROM $s GROUP BY g HAVING SUM(v) > 25"),
    "rn"   -> ((s, _) => s"SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id, v) AS rn FROM $s"),
    "rank" -> ((s, _) => s"SELECT id, g, v, RANK() OVER (PARTITION BY g ORDER BY v) AS r FROM $s"),
    "rn1" -> ((s, _) =>
      s"SELECT id, g, v FROM (SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY ts DESC, id) AS rn " +
        s"FROM $s) t WHERE rn = 1"
    ),
    "lag" -> ((s, _) => s"SELECT id, g, v, LAG(v) OVER (PARTITION BY g ORDER BY id) AS pv FROM $s"),
    "rsum" -> ((s, _) =>
      s"SELECT id, g, SUM(v) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) " +
        s"AS rs FROM $s"
    ),
    "cume" -> ((s, _) => s"SELECT id, g, CUME_DIST() OVER (PARTITION BY g ORDER BY v) AS cd FROM $s"),
    "proj" -> ((s, _) => s"SELECT id, g, v FROM $s WHERE v > 15"),
    "ij"   -> ((s, d) => s"SELECT s.id, s.v, d.label FROM $s s JOIN $d d ON s.g = d.g"),
    "lj"   -> ((s, d) => s"SELECT s.id, s.v, d.label FROM $s s LEFT JOIN $d d ON s.g = d.g"),
    "fj"   -> ((s, d) => s"SELECT s.id, s.v, d.g AS dg, d.label FROM $s s FULL OUTER JOIN $d d ON s.g = d.g")
  )

  private final class Tables(label: String) {
    val src = s"tcft_${label}_src"
    val dim = s"tcft_${label}_dim"
    sql(s"CREATE TABLE $src (id INT, g STRING, v INT, ts TIMESTAMP) USING DELTA")
    sql(
      s"INSERT INTO $src VALUES (1, 'a', 10, TIMESTAMP '2024-01-01'), (2, 'b', 20, TIMESTAMP '2024-01-02'), " +
        "(3, 'a', 30, TIMESTAMP '2024-01-03'), (4, 'b', 40, TIMESTAMP '2024-01-04')"
    )
    sql(s"CREATE TABLE $dim (g STRING, label STRING) USING DELTA")
    sql(s"INSERT INTO $dim VALUES ('a', 'A'), ('b', 'B')")

    def change(n: Int): Unit = {
      sql(s"UPDATE $src SET v = v + 1 WHERE id = 3")
      sql(s"INSERT INTO $src VALUES (${10 + n}, '${if (n % 2 == 0) "a" else "b"}', ${100 + n}, TIMESTAMP '2024-02-01')")
    }
  }

  private def refresh(mv: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> row.getAs[String]("reason")
  }

  private def target(mv: String): String = s"delta.`${mvDataLocation(mv)}`"

  private def recorded(mv: String): Long =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.lastVersion

  private def setChangeFeed(mv: String, enabled: Boolean): Unit =
    spark.sql(s"ALTER TABLE ${target(mv)} SET TBLPROPERTIES ('delta.enableChangeDataFeed'='$enabled')").collect()

  private val offAndOn: String => Unit = mv => {
    setChangeFeed(mv, enabled = false)
    setChangeFeed(mv, enabled = true)
  }

  private def create(mv: String, query: String, policy: String = ""): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') $policy " +
        s"AS $query"
    )

  /** One view per shape over fresh tables, each refreshed once; returns its name, query and incremental outcome. */
  private def views(
      label: String,
      shapes: Seq[String],
      policy: String = ""
  ): (Tables, Seq[(String, String, String)]) = {
    val tables = new Tables(label)
    val created = shapes.map { shape =>
      val mv = s"tcft_${label}_$shape"
      create(mv, queries(shape)(tables.src, tables.dim), policy)
      mv -> queries(shape)(tables.src, tables.dim)
    }
    tables.change(0)
    val refreshed = created.map { case (mv, query) =>
      val outcome = refresh(mv)._1
      withClue(mv)(outcome should not be "full_refresh_executed")
      assertMvCorrect(mv, query)
      (mv, query, outcome)
    }
    (tables, refreshed)
  }

  private def recomputesOnce(label: String, shapes: Seq[String], change: String => Unit): Unit = {
    val (tables, created) = views(label, shapes)
    created.foreach { case (mv, _, _) => change(mv) }
    tables.change(1)
    created.foreach { case (mv, query, _) =>
      withClue(mv)(refresh(mv) shouldBe rebuilt)
      assertMvCorrect(mv, query)
    }
    tables.change(2)
    created.foreach { case (mv, query, incremental) =>
      withClue(mv)(refresh(mv)._1 shouldBe incremental)
      assertMvCorrect(mv, query)
    }
  }

  it("recomputes AUTO aggregates once after the change feed of their own table was turned off and on") {
    recomputesOnce("agg", Seq("agg", "scal", "hav"), offAndOn)
  }

  it("recomputes AUTO windows once after the change feed of their own table was turned off and on") {
    recomputesOnce("win", Seq("rn", "rank", "rn1", "lag", "rsum", "cume"), offAndOn)
  }

  it("recomputes AUTO projections and joins once after the change feed of their own table was turned off and on") {
    recomputesOnce("join", Seq("proj", "ij", "lj", "fj"), offAndOn)
  }

  it("recomputes AUTO views once while the change feed of their own table stays off") {
    recomputesOnce("off", Seq("agg", "rn", "proj", "lj"), mv => setChangeFeed(mv, enabled = false))
  }

  it("refuses STRICT views after a change feed toggle until SET REFRESH POLICY FULL rebuilds them in place") {
    val (tables, created) = views("strict", Seq("agg", "rn", "proj", "lj"), "REFRESH POLICY INCREMENTAL STRICT")
    // The strict ROW_NUMBER view refreshes through a clocked program, which must report the same lag.
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("tcft_strict_rn"))
      .get
      .properties should contain key ClockedCdf.Property
    created.foreach { case (mv, _, _) => offAndOn(mv) }
    tables.change(1)
    created.foreach { case (mv, query, _) =>
      def state  = (mvDataVersion(mv), recorded(mv), spark.table(mv).collect().map(_.toString).sorted.toSeq)
      val before = state
      val error  = intercept[IllegalStateException](refresh(mv))
      error.getMessage should include("INCREMENTAL STRICT refuses a full refresh")
      error.getMessage should include("state_lag")
      error.getMessage should include("delta.enableChangeDataFeed: true -> false")
      error.getMessage should include("SET REFRESH POLICY FULL, then SET REFRESH POLICY INCREMENTAL STRICT")
      state shouldBe before
      sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY FULL")
      sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY INCREMENTAL STRICT")
      assertMvCorrect(mv, query)
    }
    tables.change(2)
    created.foreach { case (mv, query, incremental) =>
      withClue(mv)(refresh(mv)._1 shouldBe incremental)
      assertMvCorrect(mv, query)
    }
  }

  it("recomputes each end of a chain once after the change feed of its own table was toggled") {
    val tables      = new Tables("chain")
    val parent      = "tcft_chain_parent"
    val child       = "tcft_chain_child"
    val parentQuery = s"SELECT g, SUM(v) AS s, COUNT(*) AS n FROM ${tables.src} GROUP BY g"
    val childQuery  = s"SELECT g, s FROM ($parentQuery) q WHERE s > 30"
    create(parent, parentQuery)
    create(child, s"SELECT g, s FROM $parent WHERE s > 30")
    def refreshBoth(): Unit = {
      refresh(parent)
      refresh(child)
      assertMvCorrect(parent, parentQuery)
      assertMvCorrect(child, childQuery)
    }
    tables.change(0)
    refreshBoth()
    offAndOn(parent)
    tables.change(1)
    refresh(parent) shouldBe rebuilt
    refresh(child)
    assertMvCorrect(parent, parentQuery)
    assertMvCorrect(child, childQuery)
    offAndOn(child)
    tables.change(2)
    refresh(parent)._1 shouldBe "incremental_executed"
    refresh(child) shouldBe rebuilt
    assertMvCorrect(parent, parentQuery)
    assertMvCorrect(child, childQuery)
    tables.change(3)
    refreshBoth()
  }

  it("recomputes after a RESTORE of the own table to an older version, and stays incremental after one to its last") {
    val (tables, created) = views("restore", Seq("agg", "rn"))
    val (stables, strict) = views("srestore", Seq("agg", "rn"), "REFRESH POLICY INCREMENTAL STRICT")
    (created ++ strict).foreach { case (mv, _, _) =>
      spark.sql(s"RESTORE TABLE ${target(mv)} TO VERSION AS OF ${recorded(mv) - 1L}").collect()
    }
    tables.change(1)
    stables.change(1)
    created.foreach { case (mv, query, _) =>
      withClue(mv)(refresh(mv) shouldBe rebuilt)
      assertMvCorrect(mv, query)
    }
    strict.foreach { case (mv, _, _) =>
      val error = intercept[IllegalStateException](refresh(mv))
      error.getMessage should include("state_lag")
      error.getMessage should include("RESTORE")
      error.getMessage should include("SET REFRESH POLICY FULL, then SET REFRESH POLICY INCREMENTAL STRICT")
    }
    created.foreach { case (mv, _, _) =>
      val last = recorded(mv)
      spark.sql(s"INSERT INTO ${target(mv)} SELECT * FROM ${target(mv)} LIMIT 1").collect()
      spark.sql(s"RESTORE TABLE ${target(mv)} TO VERSION AS OF $last").collect()
    }
    tables.change(2)
    created.foreach { case (mv, query, incremental) =>
      withClue(mv)(refresh(mv)._1 shouldBe incremental)
      assertMvCorrect(mv, query)
    }
  }
}
