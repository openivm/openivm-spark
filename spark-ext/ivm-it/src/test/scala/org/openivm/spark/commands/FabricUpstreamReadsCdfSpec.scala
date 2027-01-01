package org.openivm.spark.commands

import java.io.File

import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A Fabric lakehouse reports a view's relation under the schema's internal database, while the view's catalog row and
  * the lock a reader takes on it keep the schema's name. A view that reads other views refreshes in `dbo` as it does
  * in `default`.
  */
class FabricUpstreamReadsCdfSpec extends IvmParitySpecBase("fabric-upstream-reads") with CdfMode {

  // The lakehouse's Tables folder, by URI, as Fabric gives it.
  private def tables = new File(warehouseDir, "Tables").toURI.toString.stripSuffix("/")

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"            -> "UTC",
    "spark.openivm.profile.refresh"         -> "true",
    FeatureGate.StateSyncAsyncEnabledKey    -> "false",
    "spark.openivm.managedTablesRoot"       -> tables,
    FeatureGate.StateSyncUriKey             -> new File(warehouseDir, "remote").toURI.toString,
    AppendOnlyProjection.EnabledKey         -> "true",
    AppendOnlyProjection.CdfUnionEnabledKey -> "true",
    LeftJoinAffectedKeys.EnabledKey         -> "true"
  )

  // Schema `dbo` of a lakehouse, which refuses a direct lookup by its own name, as Fabric does.
  private lazy val lakehouse: Unit = {
    FabricLakehouseCatalog.schema(spark, "dbo", Some(tables))
    ()
  }

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, query: String, policy: String = "INCREMENTAL STRICT"): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def steps(view: String): Seq[String] =
    sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .toSeq
      .filter(_.getAs[String]("view_name").endsWith(view.split('.').last))
      .map(_.getAs[String]("step_name"))

  it("asks the catalog little more often for a refresh in `dbo` than for one in `default`") {
    lakehouse
    // A refresh over two views: it resolves their tables once and checks, before each use, that they are the same.
    def asked(db: String): Long = {
      def named(name: String) = s"$db.frc_$name"
      sql(s"CREATE TABLE ${named("events")} (id BIGINT, k INT) USING DELTA")
      sql(s"CREATE TABLE ${named("labels")} (k INT, value STRING) USING DELTA")
      sql(s"INSERT INTO ${named("events")} VALUES (1, 1)")
      sql(s"INSERT INTO ${named("labels")} VALUES (1, 'a'), (2, 'b')")
      create(named("event_dim"), s"SELECT * FROM ${named("events")}")
      create(named("label_dim"), s"SELECT * FROM ${named("labels")}")
      val query = s"SELECT f.k, COUNT(*) AS n, MAX(d.value) AS v FROM ${named("event_dim")} f " +
        s"JOIN ${named("label_dim")} d ON f.k = d.k GROUP BY f.k"
      create(named("counted"), query)
      // The first round teaches the session where the lakehouse keeps the schema.
      val rounds = Seq(2, 3).map { id =>
        sql(s"INSERT INTO ${named("events")} VALUES ($id, ${id - 1})")
        refresh(named("event_dim"))
        val before = FabricLakehouseCatalog.lookups(spark)
        refresh(named("counted")) shouldBe "incremental_executed"
        FabricLakehouseCatalog.lookups(spark) - before
      }
      assertMvCorrect(named("counted"), query)
      rounds.last
    }
    val ordinary    = asked("default")
    val inLakehouse = asked("dbo")
    info(s"catalog lookups of the refresh: $ordinary in `default`, $inLakehouse in `dbo`")
    // The lakehouse costs a few more: where the schema is, and one resolution of each source by the database its
    // entries are under. It no longer costs a resolution of every table at every use (21 more lookups before).
    inLakehouse should be <= ordinary + 15L
  }

  Seq("dbo" -> "frl", "default" -> "frp").foreach { case (db, prefix) =>
    def named(name: String) = s"$db.${prefix}_$name"

    it(s"appends the inserts of a fact joined to a view, in `$db`") {
      if (db == "dbo") lakehouse
      sql(s"CREATE TABLE ${named("events")} (id BIGINT, k INT) USING DELTA")
      sql(s"CREATE TABLE ${named("labels")} (k INT, value STRING) USING DELTA")
      sql(s"INSERT INTO ${named("events")} VALUES (1, 1)")
      sql(s"INSERT INTO ${named("labels")} VALUES (1, 'a'), (1, 'b')")
      create(named("label_dim"), s"SELECT * FROM ${named("labels")}")
      val query = s"SELECT f.id, d.value FROM ${named("events")} f LEFT JOIN ${named("label_dim")} d ON f.k = d.k"
      create(named("joined"), query)
      sql(s"INSERT INTO ${named("events")} VALUES (2, 1), (3, 2), (4, NULL)")
      refresh(named("joined")) shouldBe "incremental_executed"
      assertMvCorrect(named("joined"), query)
      steps(named("joined")) should contain("direct_cdf_projection_append")
    }

    it(s"appends the changed UNION ALL arms joined to a view, in `$db`") {
      if (db == "dbo") lakehouse
      Seq("first", "second").foreach { arm =>
        sql(s"CREATE TABLE ${named(arm)} (id BIGINT, k INT) USING DELTA")
        sql(s"INSERT INTO ${named(arm)} VALUES (1, 1)")
      }
      sql(s"CREATE TABLE ${named("tags")} (k INT, value STRING) USING DELTA")
      sql(s"INSERT INTO ${named("tags")} VALUES (1, 'a'), (1, 'b')")
      create(named("tag_dim"), s"SELECT * FROM ${named("tags")}")
      val query =
        s"""WITH bag AS (SELECT id, k FROM ${named("first")} UNION ALL SELECT id, k FROM ${named("second")})
           |SELECT f.id, d.value FROM bag f LEFT JOIN ${named("tag_dim")} d ON f.k = d.k""".stripMargin
      create(named("unioned"), query)
      sql(s"INSERT INTO ${named("first")} VALUES (2, 1), (3, NULL)")
      sql(s"INSERT INTO ${named("second")} VALUES (4, 2)")
      refresh(named("unioned")) shouldBe "incremental_executed"
      assertMvCorrect(named("unioned"), query)
      steps(named("unioned")) should contain("direct_cdf_union_append")
    }

    it(s"merges the window keys of a fact whose view lookup changed only columns it doesn't read, in `$db`") {
      if (db == "dbo") lakehouse
      sql(s"CREATE TABLE ${named("fact")} (severity STRING, code INT, opened INT, closed INT) USING DELTA")
      sql(s"CREATE TABLE ${named("owners")} (code INT, owner STRING, note STRING) USING DELTA")
      sql(s"INSERT INTO ${named("owners")} VALUES (1, 'old', 'a'), (1, 'secondary', 'b'), (2, 'new', 'x')")
      sql(s"INSERT INTO ${named("fact")} VALUES ('crit', 1, 1, 2), ('crit', 2, 1, 3), ('warn', 3, 1, NULL)")
      create(named("owner_dim"), s"SELECT code, owner, note FROM ${named("owners")}")
      val query =
        s"""WITH changes AS (
           |  SELECT severity, owner, opened AS day, 1 AS weight
           |  FROM ${named("fact")} LEFT JOIN ${named("owner_dim")} USING (code)
           |  UNION ALL
           |  SELECT severity, owner, closed AS day, -1 AS weight
           |  FROM ${named("fact")} LEFT JOIN ${named("owner_dim")} USING (code)
           |  WHERE closed IS NOT NULL
           |), totals AS (
           |  SELECT severity, owner, day, SUM(weight) AS total FROM changes GROUP BY severity, owner, day
           |)
           |SELECT severity, owner, day, SUM(total) OVER (PARTITION BY severity, owner ORDER BY day) AS running
           |FROM totals""".stripMargin
      create(named("burndown"), query, policy = "AUTO")
      sql(s"INSERT INTO ${named("fact")} VALUES ('crit', 2, 4, NULL), ('warn', 1, 2, 5)")
      sql(s"UPDATE ${named("owners")} SET note = 'changed' WHERE code = 1 AND owner = 'old'")
      refresh(named("owner_dim")) shouldBe "incremental_executed"
      refresh(named("burndown")) shouldBe "incremental_executed"
      assertMvCorrect(named("burndown"), query)
      steps(named("burndown")) should contain("window_derived_composite_keys")
    }
    it(s"forwards the clock of a view it reads through a date-sensitive rank, in `$db`") {
      if (db == "dbo") lakehouse
      sql(s"CREATE TABLE ${named("series")} (region STRING, item INT, observed DATE) USING DELTA")
      sql(
        s"INSERT INTO ${named("series")} VALUES ('a', 1, current_date() - 3), ('a', 2, current_date() - 8), (NULL, 3, NULL)"
      )
      create(
        named("daily"),
        s"""SELECT region, item, observed, current_timestamp() AS placed FROM (SELECT *,
           |row_number() OVER (PARTITION BY region, item ORDER BY observed DESC) rn FROM ${named("series")}) t
           |WHERE rn = 1""".stripMargin
      )
      val query =
        s"""WITH scored AS (SELECT *, datediff(current_date(), observed) > 7 AS expired FROM ${named("daily")})
           |SELECT *, row_number() OVER (PARTITION BY region ORDER BY expired ASC NULLS LAST, placed DESC, item) AS pos,
           |current_timestamp() AS published FROM scored""".stripMargin
      create(named("ranked"), query)
      refresh(named("daily"))
      refresh(named("ranked")) shouldBe "incremental_executed"
      steps(named("ranked")) should contain("clock_column_forward")
      val clock = MvCatalog
        .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(named("ranked")))
        .get
        .properties(ClockedCdf.Property)
        .takeWhile(_ != '|')
      val time = java.time.Instant.parse(clock)
      assertMvCorrect(
        named("ranked"),
        query.replace(
          "current_timestamp()",
          s"timestamp_micros(${time.getEpochSecond * 1000000L + time.getNano / 1000})"
        )
      )
    }
  }
}
