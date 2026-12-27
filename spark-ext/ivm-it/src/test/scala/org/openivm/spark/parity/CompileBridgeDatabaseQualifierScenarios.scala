package org.openivm.spark.parity

import org.openivm.spark.common.MvCatalog
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode}

import scala.util.Try

/** A column qualified with its database, as `d.facts.sid`, which is how dbt writes `{{ ref('facts') }}.sid`, kept the
  * database in the text the compile bridge hands the native compiler. The native compiler names each input by its table
  * name, so it couldn't bind the column: AUTO fell back to a full refresh and INCREMENTAL STRICT refused the view (#435).
  * Each view keeps its incremental refresh and returns Spark's rows at CREATE and after every refresh. A qualifier that
  * only another query block's input names, as another arm of a set operation, a subquery or a CTE body, keeps its text,
  * as Spark binds it within its own block, here to a struct column. A source read by its database stays the source
  * beside a CTE that has its table's name, which a bare name would read (#521). Two inputs that
  * share a table name across databases can't be told apart by that name, so such a view still refreshes only in full,
  * which STRICT refuses with its reason.
  */
abstract class CompileBridgeDatabaseQualifierScenarios(name: String) extends CompileBridgeRefreshScenarios(name) {
  self: IvmParityMode =>

  /** `<db>.facts` and `<db>.dims`, and rounds of changes to both. */
  private def source(db: String): Seq[Seq[String]] = {
    sql(s"CREATE DATABASE IF NOT EXISTS $db")
    sql(s"CREATE TABLE $db.facts (id INT, sid STRING, v INT) USING DELTA")
    sql(s"CREATE TABLE $db.dims (sid STRING, label STRING) USING DELTA")
    sql(s"INSERT INTO $db.facts VALUES (1, 's1', 8), (2, 's2', 15), (3, 's1', 22)")
    sql(s"INSERT INTO $db.dims VALUES ('s1', 'one'), ('s2', 'two')")
    Seq(
      Seq(s"INSERT INTO $db.facts VALUES (4, 's2', 30), (5, 's3', 1)", s"INSERT INTO $db.dims VALUES ('s3', 'three')"),
      Seq(s"UPDATE $db.facts SET v = v + 1 WHERE sid = 's1'", s"DELETE FROM $db.facts WHERE id = 2"),
      Seq(s"DELETE FROM $db.dims WHERE sid = 's2'", s"INSERT INTO $db.facts VALUES (6, 's1', 4)")
    )
  }

  it("maintains columns qualified with their database in the select list, expressions, WHERE and GROUP BY") {
    val rounds = source("cdq_g")
    check(
      "cdq_g",
      Seq(
        (
          "v1",
          "SELECT cdq_g.facts.sid, COUNT(*) AS n, SUM(cdq_g.facts.v) AS s FROM cdq_g.facts GROUP BY cdq_g.facts.sid",
          "AGGREGATE_GROUP"
        ),
        (
          "v2",
          "SELECT cdq_g.facts.id, cdq_g.facts.v * 2 + 1 AS w, CASE WHEN cdq_g.facts.v > 10 THEN 'hi' ELSE 'lo' END " +
            "AS band FROM cdq_g.facts WHERE cdq_g.facts.v > 5",
          "SIMPLE_PROJECTION"
        ),
        ("v3", "SELECT cdq_g.facts.* FROM cdq_g.facts WHERE cdq_g.facts.sid <> 's3'", "SIMPLE_PROJECTION")
      ),
      rounds
    )
  }

  it("maintains joins whose conditions qualify each side with its database") {
    val rounds = source("cdq_j")
    source("cdq_k")
    check(
      "cdq_j",
      Seq(
        (
          "v1",
          "SELECT cdq_j.facts.id, cdq_k.dims.label FROM cdq_j.facts JOIN cdq_k.dims ON cdq_j.facts.sid = cdq_k.dims.sid",
          "SIMPLE_PROJECTION"
        ),
        (
          "v2",
          "SELECT cdq_j.facts.id, cdq_j.dims.label FROM cdq_j.facts LEFT JOIN cdq_j.dims " +
            "ON cdq_j.facts.sid = cdq_j.dims.sid WHERE cdq_j.facts.v > 5",
          "SIMPLE_PROJECTION"
        )
      ),
      rounds
    )
  }

  it("maintains columns qualified with their catalog and database, and a window ordered by one") {
    val rounds = source("cdq_c")
    check(
      "cdq_c",
      Seq(
        (
          "v1",
          "SELECT spark_catalog.cdq_c.facts.sid, SUM(spark_catalog.cdq_c.facts.v) AS s " +
            "FROM spark_catalog.cdq_c.facts GROUP BY spark_catalog.cdq_c.facts.sid",
          "AGGREGATE_GROUP"
        ),
        (
          "v2",
          "SELECT spark_catalog.cdq_c.facts.id, cdq_c.facts.v FROM cdq_c.facts WHERE spark_catalog.cdq_c.facts.v > 5",
          "SIMPLE_PROJECTION"
        ),
        (
          "v3",
          "SELECT cdq_c.facts.id, cdq_c.facts.v FROM spark_catalog.cdq_c.facts WHERE cdq_c.facts.v > 5",
          "SIMPLE_PROJECTION"
        ),
        (
          "v4",
          "SELECT cdq_c.facts.id, ROW_NUMBER() OVER (PARTITION BY cdq_c.facts.sid " +
            "ORDER BY cdq_c.facts.v DESC, cdq_c.facts.id) AS r FROM cdq_c.facts",
          "WINDOW_PARTITION"
        )
      ),
      rounds
    )
  }

  it("keeps a qualifier that only another query block's input names, which Spark binds to a struct column") {
    sql("CREATE DATABASE IF NOT EXISTS cdq_q")
    sql("CREATE DATABASE IF NOT EXISTS cdq_s")
    // `cdq_s` is also a struct column of `cdq_q.src`. Where `cdq_q.src AS facts` is the only input, `cdq_s.facts.v` is
    // that struct's field, 7, not the alias's own column `v`, 999.
    sql("CREATE TABLE cdq_q.src (cdq_s STRUCT<facts: STRUCT<v: INT>>, v INT) USING DELTA")
    sql("CREATE TABLE cdq_s.facts (v INT) USING DELTA")
    sql("INSERT INTO cdq_q.src VALUES (named_struct('facts', named_struct('v', 7)), 999)")
    sql("INSERT INTO cdq_s.facts VALUES (23), (999)")
    val nested = "SELECT cdq_s.facts.v AS wanted FROM cdq_q.src AS facts"
    check(
      "cdq_b",
      Seq(
        ("v1", s"$nested UNION ALL SELECT v AS wanted FROM cdq_s.facts", "SIMPLE_PROJECTION"),
        ("v2", s"$nested WHERE facts.v IN (SELECT v FROM cdq_s.facts)", "SIMPLE_PROJECTION"),
        (
          "v3",
          s"WITH f AS (SELECT cdq_s.facts.v FROM cdq_s.facts) $nested UNION ALL SELECT v FROM f",
          "SIMPLE_PROJECTION"
        )
      ),
      Seq(
        Seq(
          "INSERT INTO cdq_q.src VALUES (named_struct('facts', named_struct('v', 8)), 23)",
          "INSERT INTO cdq_s.facts VALUES (24)"
        ),
        Seq("UPDATE cdq_q.src SET v = 24 WHERE v = 999", "DELETE FROM cdq_s.facts WHERE v = 23")
      )
    )
  }

  it("reads a source a CTE of its table's name would shadow by its database, as Spark does") {
    sql("CREATE DATABASE IF NOT EXISTS cdq_m")
    sql("CREATE DATABASE IF NOT EXISTS cdq_n")
    // Spark reads `cdq_n.facts` as the table beside a CTE named `facts`; a bare `facts` would read the CTE (#521).
    sql("CREATE TABLE cdq_m.src (cdq_n STRUCT<facts: STRUCT<v: INT>>, v INT) USING DELTA")
    sql("CREATE TABLE cdq_n.facts (v INT) USING DELTA")
    sql("INSERT INTO cdq_m.src VALUES (named_struct('facts', named_struct('v', 7)), 999)")
    sql("INSERT INTO cdq_n.facts VALUES (23), (999)")
    val imported = "WITH facts AS (SELECT * FROM cdq_n.facts)"
    check(
      "cdq_w",
      Seq(
        ("v1", "WITH facts AS (SELECT v FROM cdq_m.src) SELECT v FROM cdq_n.facts", "SIMPLE_PROJECTION"),
        (
          "v2",
          "WITH facts AS (SELECT cdq_n, v FROM cdq_m.src) SELECT cdq_n.facts.v AS wanted FROM facts " +
            "UNION ALL SELECT v FROM cdq_n.facts",
          "SIMPLE_PROJECTION"
        ),
        ("v3", s"$imported SELECT v FROM facts", "SIMPLE_PROJECTION"),
        (
          "v4",
          s"$imported SELECT facts.v, s.v AS w FROM facts JOIN cdq_m.src AS s ON facts.v = s.v",
          "SIMPLE_PROJECTION"
        )
      ),
      Seq(
        Seq(
          "INSERT INTO cdq_m.src VALUES (named_struct('facts', named_struct('v', 8)), 23)",
          "INSERT INTO cdq_n.facts VALUES (24)"
        ),
        Seq("UPDATE cdq_m.src SET v = 24 WHERE v = 999", "DELETE FROM cdq_n.facts WHERE v = 23")
      )
    )
  }

  it("refuses two inputs that share a table name across databases rather than bind one's columns to the other") {
    val rounds = source("cdq_x")
    source("cdq_y")
    val queries = Seq(
      "SELECT cdq_x.facts.id, cdq_y.facts.v FROM cdq_x.facts JOIN cdq_y.facts ON cdq_x.facts.id = cdq_y.facts.id",
      "SELECT x.id, y.v FROM cdq_x.facts x JOIN cdq_y.facts y ON x.id = y.id"
    )
    queries.zipWithIndex.foreach { case (query, i) =>
      withClue(s"query ${i + 1}: ") {
        val refused = Try(create(s"cdq_x_v${i}_s", "INCREMENTAL STRICT", query)).failed.get.getMessage
        if (modeLabel == "cdf") refused should include("requires distinct source table names")
        else {
          refused should include("share the table name facts")
          create(s"cdq_x_v${i}_a", "AUTO", query)
          val view = spark.sessionState.sqlParser.parseTableIdentifier(s"cdq_x_v${i}_a")
          MvCatalog.lookup(spark, view).get.refreshTypeName shouldBe "FULL_REFRESH"
        }
      }
    }
    if (modeLabel != "cdf") rounds.foreach { statements =>
      statements.foreach(statement => sql(statement))
      sql("UPDATE cdq_y.facts SET v = v + 100 WHERE id = 1")
      queries.indices.foreach { i =>
        refresh(s"cdq_x_v${i}_a")
        val (view, expected) = (spark.table(s"cdq_x_v${i}_a"), spark.sql(queries(i)))
        view.exceptAll(expected).count() shouldBe 0L
        expected.exceptAll(view).count() shouldBe 0L
      }
    }
  }
}

class CompileBridgeDatabaseQualifierSpec
    extends CompileBridgeDatabaseQualifierScenarios("compile-bridge-database-qualifier")
    with InterceptMode

class CompileBridgeDatabaseQualifierCdfSpec
    extends CompileBridgeDatabaseQualifierScenarios("compile-bridge-database-qualifier")
    with CdfMode
