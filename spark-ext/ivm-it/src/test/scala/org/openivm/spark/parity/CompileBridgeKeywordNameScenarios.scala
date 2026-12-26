package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode}

/** A definition may name a relation, a column or a CTE with a word DuckDB's parser reads as a keyword, as the alias `do`
  * in `deployment_owner do`, or alias a column with one without AS, as `year`. Spark reads each as a name, but the
  * native compiler failed to parse the definition, so AUTO fell back to a full refresh and INCREMENTAL STRICT refused it
  * (#368). A view named with such a word, as `select` or `pivot`, failed the same way, as did a view over a source table
  * named with one, as `do` (#397). Each view keeps its incremental refresh and returns Spark's rows at CREATE and after
  * every refresh.
  */
abstract class CompileBridgeKeywordNameScenarios(name: String) extends CompileBridgeRefreshScenarios(name) {
  self: IvmParityMode =>

  private def tables(prefix: String): Seq[Seq[String]] = {
    sql(s"CREATE TABLE ${prefix}_base (k INT, v STRING, do STRING, qualify INT) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_own (k INT, owner STRING) USING DELTA")
    sql(s"INSERT INTO ${prefix}_base VALUES (1, 'a', 'x', 1), (2, 'b', 'y', 2), (3, 'c', NULL, 3)")
    sql(s"INSERT INTO ${prefix}_own VALUES (1, 'o1'), (3, 'o3,p3')")
    Seq(
      Seq(s"INSERT INTO ${prefix}_base VALUES (4, 'd', 'z', 4)", s"INSERT INTO ${prefix}_own VALUES (4, 'o4')"),
      Seq(s"DELETE FROM ${prefix}_own WHERE k = 1", s"UPDATE ${prefix}_base SET do = 'w', v = 'bb' WHERE k = 2")
    )
  }

  it("compiles a relation alias DuckDB reserves, as `do` in a join") {
    val rounds = tables("ckn_j")
    check(
      "ckn_j",
      Seq(
        ("v1", "SELECT x.k, do.owner FROM ckn_j_base x LEFT JOIN ckn_j_own do ON x.k = do.k", "SIMPLE_PROJECTION"),
        (
          "v2",
          "SELECT do.k, qualify.owner FROM ckn_j_base do JOIN ckn_j_own qualify ON do.k = qualify.k",
          "SIMPLE_PROJECTION"
        )
      ),
      rounds
    )
  }

  it("compiles CTE, subquery and column list names DuckDB reserves") {
    val rounds = tables("ckn_c")
    check(
      "ckn_c",
      Seq(
        (
          "v1",
          "WITH do AS (SELECT k, v FROM ckn_c_base), recursive(k, do) AS (SELECT k, owner FROM ckn_c_own) " +
            "SELECT do.k, do.v, recursive.do FROM do JOIN recursive ON do.k = recursive.k",
          "SIMPLE_PROJECTION"
        ),
        ("v2", "SELECT y.do, y.w FROM (SELECT k, v FROM ckn_c_base) AS y(do, w)", "SIMPLE_PROJECTION"),
        ("v3", "SELECT do.* FROM (SELECT k, v FROM ckn_c_base) do", "SIMPLE_PROJECTION")
      ),
      rounds
    )
  }

  it("compiles columns that DuckDB reads as keywords, named or aliased without AS") {
    val rounds = tables("ckn_n")
    check(
      "ckn_n",
      Seq(
        ("v1", "SELECT k, do, qualify FROM ckn_n_base WHERE do <> 'z' AND qualify > 0", "SIMPLE_PROJECTION"),
        ("v2", "SELECT k do, k + 1 year, v replace, k * 2 filter, v over FROM ckn_n_base", "SIMPLE_PROJECTION"),
        ("v3", "SELECT do.v, COUNT(*) AS n, MAX(do.k) AS pivot FROM ckn_n_base do GROUP BY do.v", "AGGREGATE_GROUP"),
        ("v4", "SELECT v, COUNT(*) AS n FROM ckn_n_base GROUP BY ALL", "AGGREGATE_GROUP")
      ),
      rounds
    )
  }

  it("maintains views whose own names DuckDB reserves") {
    val rounds = tables("ckn_v")
    checkNamed(
      Seq(
        ("`select`", "AUTO", "SELECT k, v FROM ckn_v_base WHERE k > 1", "SIMPLE_PROJECTION"),
        ("`order`", "INCREMENTAL STRICT", "SELECT k, v FROM ckn_v_base WHERE k > 1", "SIMPLE_PROJECTION"),
        ("`all`", "AUTO", "SELECT v, COUNT(*) AS n FROM ckn_v_base GROUP BY v", "AGGREGATE_GROUP"),
        ("`pivot`", "INCREMENTAL STRICT", "SELECT v, COUNT(*) AS n FROM ckn_v_base GROUP BY v", "AGGREGATE_GROUP")
      ),
      rounds
    )
  }

  it("maintains views over source tables named with words DuckDB reserves") {
    // A view of this suite's default database is named `pivot`, so that source lives in a database of its own.
    sql("CREATE DATABASE ckn_r")
    sql("CREATE TABLE do (k INT, v STRING) USING DELTA")
    sql("CREATE TABLE qualify (k INT, w STRING) USING DELTA")
    sql("CREATE TABLE ckn_r.pivot (k INT, n INT) USING DELTA")
    sql("INSERT INTO do VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    sql("INSERT INTO qualify VALUES (1, 'x'), (3, 'y')")
    sql("INSERT INTO ckn_r.pivot VALUES (1, 10), (2, 20), (2, 5)")
    check(
      "ckn_r",
      Seq(
        ("v1", "SELECT k, v FROM do WHERE k > 0", "SIMPLE_PROJECTION"),
        (
          "v2",
          "SELECT default.do.k, default.do.v, q.w FROM default.do JOIN qualify q ON default.do.k = q.k",
          "SIMPLE_PROJECTION"
        ),
        (
          "v3",
          "SELECT pivot.k, COUNT(*) AS c, SUM(pivot.n) AS s FROM spark_catalog.ckn_r.pivot GROUP BY pivot.k",
          "AGGREGATE_GROUP"
        ),
        ("v4", "SELECT k, n, row_number() OVER (PARTITION BY k ORDER BY n) AS rn FROM ckn_r.pivot", "WINDOW_PARTITION")
      ),
      Seq(
        Seq(
          "INSERT INTO do VALUES (4, 'd')",
          "INSERT INTO qualify VALUES (4, 'z')",
          "INSERT INTO ckn_r.pivot VALUES (4, 40), (2, 30)"
        ),
        Seq(
          "UPDATE do SET v = 'bb' WHERE k = 2",
          "UPDATE qualify SET w = 'xx' WHERE k = 1",
          "UPDATE ckn_r.pivot SET n = 7 WHERE n = 5"
        ),
        Seq("DELETE FROM do WHERE k = 3", "DELETE FROM qualify WHERE k = 4", "DELETE FROM ckn_r.pivot WHERE k = 1")
      )
    )
  }

  it("keeps a reserved alias in the columns of expressions Spark evaluates") {
    val rounds = tables("ckn_s")
    check(
      "ckn_s",
      Seq(
        ("v1", "SELECT LOWER(do.owner) AS o, do.k FROM ckn_s_own do", "SIMPLE_PROJECTION"),
        (
          "v2",
          "SELECT do.k, concat_ws(';', transform(split(do.owner, ','), x -> concat(x, do.owner))) AS t " +
            "FROM ckn_s_own do",
          "SIMPLE_PROJECTION"
        ),
        (
          "v3",
          "SELECT do.k, row_number() OVER (PARTITION BY do.owner ORDER BY do.k) AS rn FROM ckn_s_own do",
          "WINDOW_PARTITION"
        )
      ),
      rounds
    )
  }
}

class CompileBridgeKeywordNameSpec
    extends CompileBridgeKeywordNameScenarios("compile-bridge-keyword-name")
    with InterceptMode

class CompileBridgeKeywordNameCdfSpec
    extends CompileBridgeKeywordNameScenarios("compile-bridge-keyword-name")
    with CdfMode
