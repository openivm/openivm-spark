package org.openivm.spark.commands

import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** STRICT views whose keyed refresh reads an input's change rows after a RESTORE or a property change on it (#317).
  * A commit that keeps how the input's rows are read is applied, as the STRICT inner and full outer joins apply it.
  * One that changes how they are read is a typed STRICT refusal that AUTO recovers from.
  */
class StrictLookupHistoryCdfSpec extends IvmParitySpecBase("strict-lookup-history") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(
      FeatureGate.StateSyncAsyncEnabledKey   -> "false",
      "spark.databricks.delta.stats.collect" -> "true",
      "spark.sql.autoBroadcastJoinThreshold" -> "10485760"
    )

  private val hash   = "0123456789abcdef0123456789abcdef"
  private val props  = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')"
  private val strict = s"$props REFRESH POLICY INCREMENTAL STRICT"
  private val keyed  = "incremental_executed" -> "left_join_affected_keys"

  private def guarded(view: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> row.getAs[String]("reason")
  }

  private def latest(table: String): Long =
    sql(s"DESCRIBE HISTORY $table LIMIT 1").select("version").head().getLong(0)

  private final class Lookup(label: String, deletionVectors: Boolean = false) {
    val src = s"slh_${label}_src"
    val dim = s"slh_${label}_dim"
    sql(s"CREATE TABLE $src (id INT, g STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30), (4, 'c', 40)")
    sql(
      s"CREATE TABLE $dim (g STRING, label STRING) USING DELTA " +
        s"TBLPROPERTIES ('delta.enableDeletionVectors'='$deletionVectors')"
    )
    sql(s"INSERT INTO $dim VALUES ('a', 'A'), ('b', 'B')")

    def query(join: String = "LEFT JOIN"): String =
      s"SELECT s.id, s.v, d.g AS dg, d.label FROM $src s $join $dim d ON s.g = d.g"

    def view(suffix: String, join: String = "LEFT JOIN", policy: String = strict): String = {
      val name = s"slh_${label}_$suffix"
      sql(s"CREATE MATERIALIZED VIEW $name $policy AS ${query(join)}")
      name
    }
  }

  it("applies a lookup RESTORE back to the version the view read, then keeps refreshing incrementally") {
    val lookup = new Lookup("back")
    val view   = lookup.view("mv")
    val read   = latest(lookup.dim)
    sql(s"UPDATE ${lookup.dim} SET label = 'B2' WHERE g = 'b'")
    sql(s"INSERT INTO ${lookup.dim} VALUES ('c', 'C')")
    sql(s"RESTORE TABLE ${lookup.dim} TO VERSION AS OF $read")
    guarded(view) shouldBe keyed
    assertMvCorrect(view, lookup.query())
    sql(s"INSERT INTO ${lookup.src} VALUES (5, 'b', 50)")
    guarded(view)._1 shouldBe "incremental_executed"
    assertMvCorrect(view, lookup.query())
    sql(s"UPDATE ${lookup.dim} SET label = 'A3' WHERE g = 'a'")
    guarded(view) shouldBe keyed
    assertMvCorrect(view, lookup.query())
  }

  it("applies a lookup RESTORE with deletion vectors to a version older than the view read") {
    val lookup = new Lookup("older", deletionVectors = true)
    val first  = latest(lookup.dim)
    sql(s"UPDATE ${lookup.dim} SET label = 'B1' WHERE g = 'b'")
    val view = lookup.view("mv")
    sql(s"DELETE FROM ${lookup.dim} WHERE g = 'a'")
    sql(s"INSERT INTO ${lookup.dim} VALUES ('c', 'C')")
    sql(s"RESTORE TABLE ${lookup.dim} TO VERSION AS OF $first")
    sql(s"INSERT INTO ${lookup.src} VALUES (5, 'c', 50)")
    guarded(view) shouldBe keyed
    assertMvCorrect(view, lookup.query())
    guarded(view)._1 shouldBe "no_pending_deltas"
  }

  it("applies a lookup RESTORE across read-neutral property changes") {
    val lookup = new Lookup("neutral")
    val view   = lookup.view("mv")
    val read   = latest(lookup.dim)
    sql(
      s"ALTER TABLE ${lookup.dim} SET TBLPROPERTIES ('delta.autoOptimize.optimizeWrite'='true', " +
        "'delta.autoOptimize.autoCompact'='true', 'delta.logRetentionDuration'='interval 60 days')"
    )
    sql(s"UPDATE ${lookup.dim} SET label = 'A2' WHERE g = 'a'")
    sql(s"RESTORE TABLE ${lookup.dim} TO VERSION AS OF $read")
    guarded(view) shouldBe keyed
    assertMvCorrect(view, lookup.query())
  }

  it("keeps auto-optimize, retention and deletion vector property changes on a lookup incremental") {
    val lookup = new Lookup("autoopt", deletionVectors = true)
    val view   = lookup.view("mv")
    sql(s"UPDATE ${lookup.dim} SET label = 'B2' WHERE g = 'b'")
    sql(s"INSERT INTO ${lookup.dim} VALUES ('c', 'C')")
    sql(
      s"ALTER TABLE ${lookup.dim} SET TBLPROPERTIES " +
        "('delta.autoOptimize.optimizeWrite'='true', 'delta.autoOptimize.autoCompact'='true')"
    )
    sql(s"INSERT INTO ${lookup.src} VALUES (15, 'c', 150)")
    guarded(view) shouldBe keyed
    assertMvCorrect(view, lookup.query())
    sql(
      s"ALTER TABLE ${lookup.dim} SET TBLPROPERTIES " +
        "('delta.deletedFileRetentionDuration'='interval 8 days', 'delta.enableDeletionVectors'='false')"
    )
    sql(s"UPDATE ${lookup.dim} SET label = 'A3' WHERE g = 'a'")
    guarded(view) shouldBe keyed
    assertMvCorrect(view, lookup.query())
  }

  it("refuses a lookup RESTORE across a property change it cannot classify until AUTO applies it") {
    val lookup = new Lookup("contract", deletionVectors = true)
    val first  = latest(lookup.dim)
    sql(s"ALTER TABLE ${lookup.dim} SET TBLPROPERTIES ('delta.randomPrefixLength'='3')")
    val view = lookup.view("mv")
    sql(s"UPDATE ${lookup.dim} SET label = 'B2' WHERE g = 'b'")
    sql(s"RESTORE TABLE ${lookup.dim} TO VERSION AS OF $first")
    sql(s"INSERT INTO ${lookup.src} VALUES (5, 'b', 50)")
    def state = {
      val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
      (
        mvDataVersion(view),
        meta.lastVersion,
        meta.changeWatermarks,
        CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables),
        spark.table(view).collect().map(_.toString).sorted.toSeq
      )
    }
    val before = state
    (1 to 2).foreach { _ =>
      val refusal = intercept[IllegalStateException](guarded(view)).getMessage
      refusal should startWith(s"INCREMENTAL STRICT refuses a full refresh of ")
      refusal should include("unverified_input_history")
      refusal.toLowerCase(java.util.Locale.ROOT) should include("delta.randomprefixlength: 3 -> unset")
      refusal should include(s"SET REFRESH POLICY AUTO")
      state shouldBe before
    }
    sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY AUTO")
    guarded(view)._1 shouldBe "incremental_executed"
    assertMvCorrect(view, lookup.query())
    sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT")
    sql(s"UPDATE ${lookup.dim} SET label = 'A3' WHERE g = 'a'")
    guarded(view) shouldBe keyed
    assertMvCorrect(view, lookup.query())
  }

  it("keeps AUTO LEFT JOIN and STRICT INNER and FULL OUTER JOIN incremental through the same lookup history") {
    val lookup = new Lookup("controls", deletionVectors = true)
    val views = Seq(
      lookup.view("lja", policy = props)    -> "LEFT JOIN",
      lookup.view("ijs", "JOIN")            -> "JOIN",
      lookup.view("fjs", "FULL OUTER JOIN") -> "FULL OUTER JOIN"
    )
    def check(): Unit = views.foreach { case (view, join) =>
      withClue(s"$view: ") {
        guarded(view)._1 shouldBe "incremental_executed"
        assertMvCorrect(view, lookup.query(join))
      }
    }
    val read = latest(lookup.dim)
    sql(s"UPDATE ${lookup.dim} SET label = 'B2' WHERE g = 'b'")
    sql(s"INSERT INTO ${lookup.dim} VALUES ('c', 'C')")
    sql(s"RESTORE TABLE ${lookup.dim} TO VERSION AS OF $read")
    sql(s"INSERT INTO ${lookup.src} VALUES (5, 'b', 50)")
    check()
    sql(
      s"ALTER TABLE ${lookup.dim} SET TBLPROPERTIES " +
        "('delta.autoOptimize.optimizeWrite'='true', 'delta.autoOptimize.autoCompact'='true')"
    )
    sql(s"UPDATE ${lookup.dim} SET label = 'A3' WHERE g = 'a'")
    sql(s"INSERT INTO ${lookup.src} VALUES (6, 'c', 60)")
    check()
  }

  // A lookup RESTORE to a version older than the one the view read, so the rows the view reads change.
  private def restoreOlderLookup(lookup: Lookup, view: String, body: String): Unit = {
    val first = latest(lookup.dim)
    sql(s"UPDATE ${lookup.dim} SET label = 'B2' WHERE g = 'b'")
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    sql(s"INSERT INTO ${lookup.dim} VALUES ('c', 'C')")
    sql(s"RESTORE TABLE ${lookup.dim} TO VERSION AS OF $first")
  }

  it("applies a lookup RESTORE through the keyed route of a STRICT partitioned window") {
    val lookup = new Lookup("window")
    val body =
      s"""WITH facts AS (SELECT id, g, v, COUNT(*) OVER (PARTITION BY g) AS n FROM ${lookup.src}),
         |labels AS (SELECT g, label, ROW_NUMBER() OVER (PARTITION BY g ORDER BY label DESC) AS rn
         |FROM ${lookup.dim})
         |SELECT f.id, f.g, f.v, f.n, l.label FROM facts f LEFT JOIN labels l ON f.g = l.g AND l.rn = 1""".stripMargin
    sql(s"INSERT INTO ${lookup.src} VALUES (5, 'untouched', 50)")
    restoreOlderLookup(lookup, "slh_window_mv", body)
    val version = mvDataVersion("slh_window_mv")
    guarded("slh_window_mv")._1 shouldBe "incremental_executed"
    assertMvCorrect("slh_window_mv", body)

    // The compiler can now scope both inputs by g directly. Check the actual
    // change feed so either keyed execution path must leave other partitions alone.
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation("slh_window_mv"))
      .select("g", "label", "_change_type")
      .collect()
    changes.toSeq should contain theSameElementsAs Seq(
      org.apache.spark.sql.Row("b", "B2", "delete"),
      org.apache.spark.sql.Row("b", "B", "insert")
    )
  }

  it("applies a lookup RESTORE through the keyed route of a STRICT joined GROUP_RECOMPUTE") {
    val lookup = new Lookup("group")
    val body =
      s"""SELECT s.g, d.label, SUM(s.v) AS total, MIN(TO_JSON(NAMED_STRUCT('id', s.id))) AS sample
         |FROM ${lookup.src} s LEFT JOIN ${lookup.dim} d ON s.g = d.g GROUP BY s.g, d.label""".stripMargin
    restoreOlderLookup(lookup, "slh_group_mv", body)
    guarded("slh_group_mv") shouldBe ("incremental_executed" -> "group_recompute_keys")
    assertMvCorrect("slh_group_mv", body)
  }
}
