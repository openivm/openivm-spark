package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationRef, LogicalPlan}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.util.UUID

class TieOrderSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    val warehouse = new File(s"target/test-warehouse-tie-order-${UUID.randomUUID().toString.take(8)}")
    spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("TieOrderSpec")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .getOrCreate()
    Seq(
      "tie_src (k INT, t INT, v STRING, w DOUBLE)",
      "tie_maps (k INT, t INT, region STRING, instance STRING, m MAP<STRING, INT>)",
      "tie_wide (k INT, t INT, region STRING, instance STRING, subscription STRING)",
      "tie_words (k INT, t INT, `Group` STRING)"
    ).foreach(table => spark.sql(s"CREATE TABLE $table USING parquet"))
  }

  override def afterAll(): Unit = if (spark != null) spark.stop()

  private def plan(query: String): LogicalPlan      = spark.sql(query).queryExecution.analyzed
  private def findings(query: String): Seq[Finding] = TieOrder.findings(spark, plan(query))
  private def codes(query: String): Seq[String]     = findings(query).map(_.code)

  private def latest(tiebreak: String): String =
    "WITH r AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC" + tiebreak +
      ") AS rn FROM tie_src) SELECT k, t, v, w FROM r WHERE rn = 1"

  it("flags windows that number, offset or pick rows within ties unless their order is total") {
    val window = Seq(TieOrder.WindowCode)
    Seq(
      latest("")            -> window,
      latest(", struct(*)") -> Nil,
      "SELECT k, coalesce(v, 'x') c, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t, struct(*)) rn FROM tie_src" -> Nil,
      latest(", v, w")                                                                                         -> Nil,
      "SELECT k, RANK() OVER (PARTITION BY k ORDER BY t) r FROM tie_src"                                       -> Nil,
      "SELECT k, DENSE_RANK() OVER (PARTITION BY k ORDER BY t) r FROM tie_src"                                 -> Nil,
      "SELECT k, NTILE(2) OVER (PARTITION BY k ORDER BY t) n FROM tie_src"                                     -> Nil,
      "SELECT *, NTILE(2) OVER (PARTITION BY k ORDER BY t) n FROM tie_src"                        -> window,
      "SELECT k, LAG(v) OVER (PARTITION BY k ORDER BY t) p FROM tie_src"                          -> window,
      "SELECT k, FIRST_VALUE(v) OVER (PARTITION BY k ORDER BY t) f FROM tie_src"                  -> window,
      "SELECT k, SUM(w) OVER (PARTITION BY k ORDER BY t) s FROM tie_src"                          -> Nil,
      "SELECT k, SUM(w) OVER (PARTITION BY k ORDER BY t ROWS UNBOUNDED PRECEDING) s FROM tie_src" -> window,
      // A running ROWS total gives identical rows different values, which another window can then number either way.
      "SELECT *, ROW_NUMBER() OVER (ORDER BY k, struct(*)) pos, " +
        "SUM(w) OVER (PARTITION BY k ORDER BY t, struct(*) ROWS UNBOUNDED PRECEDING) s FROM tie_src"         -> window,
      "SELECT *, ROW_NUMBER() OVER (ORDER BY k, struct(*)) pos, SUM(w) OVER (PARTITION BY k) s FROM tie_src" -> Nil,
      "SELECT *, MAX(t) OVER () m, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, struct(*)) rn FROM tie_src" -> Nil
    ).foreach { case (query, expected) => withClue(query)(codes(query) shouldBe expected) }
    findings(
      "SELECT *, LAG(w) OVER (PARTITION BY k ORDER BY t, struct(*)) p, " +
        "ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, struct(*)) rn FROM tie_src"
    ).map(_.message).mkString should include("comes from another window of this SELECT")
    val nested = findings(
      "SELECT *, CAST(LAG(w) OVER (PARTITION BY k ORDER BY t, struct(*)) AS BIGINT) p, " +
        "CAST(ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, struct(*)) AS BIGINT) rn FROM tie_src"
    ).map(_.message).mkString
    nested should include("is another window of this SELECT")
    nested should not include "_we"
  }

  it("accepts an order made total by a GROUP BY or latest-row key of its input") {
    val joined = (order: String) =>
      "WITH b AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, struct(*)) rn FROM tie_src) " +
        s"SELECT b.k, b.v, d.t, d.w, ROW_NUMBER() OVER (PARTITION BY b.k ORDER BY $order) r " +
        "FROM b LEFT JOIN tie_src d ON b.k = d.k WHERE b.rn = 1"
    Seq(
      "SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY d DESC) rn " +
        "FROM (SELECT k, t AS d, MAX(w) AS w FROM tie_src GROUP BY k, t)",
      "SELECT *, ROW_NUMBER() OVER (PARTITION BY v ORDER BY k) rn FROM (" + latest(", struct(*)") + ")",
      joined("d.t DESC, d.w"),
      // A spine of distinct keys left-joined to facts grouped by them is unique per key, so rolling sums ordered by
      // that key don't tie.
      "SELECT *, SUM(n) OVER (PARTITION BY s.k ORDER BY s.t ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) a, " +
        "SUM(n) OVER (PARTITION BY s.k ORDER BY s.t ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) b FROM (" +
        "SELECT d.k, e.t FROM (SELECT DISTINCT k FROM tie_src) d CROSS JOIN (SELECT DISTINCT t FROM tie_src) e) s " +
        "LEFT JOIN (SELECT k, t, COUNT(*) n FROM tie_src GROUP BY k, t) f ON s.k = f.k AND s.t = f.t"
    ).foreach(query => withClue(query)(codes(query) shouldBe Nil))
    codes("SELECT *, ROW_NUMBER() OVER (PARTITION BY v ORDER BY k) rn FROM tie_src") shouldBe Seq(TieOrder.WindowCode)
    codes(joined("d.t DESC")) shouldBe Seq(TieOrder.WindowCode)
  }

  it("flags aggregates that keep an arbitrary row or list rows in read order") {
    val aggregate = Seq(TieOrder.AggregateCode)
    Seq(
      "SELECT k, first(v) f FROM tie_src GROUP BY k"                                         -> aggregate,
      "SELECT k, MAX(v) f FROM tie_src GROUP BY k"                                           -> Nil,
      "SELECT k, max_by(v, t) f FROM tie_src GROUP BY k"                                     -> aggregate,
      "SELECT k, max_by(v, struct(t, *)) f FROM tie_src GROUP BY k"                          -> Nil,
      "SELECT k, max_by(v, struct(t, v)) f FROM tie_src GROUP BY k"                          -> Nil,
      "SELECT k, max_by(v, CASE WHEN w > 0 THEN struct(t, v) END) f FROM tie_src GROUP BY k" -> Nil,
      "SELECT k, min_by(v, IF(w > 0, struct(t, v), NULL)) f FROM tie_src GROUP BY k"         -> Nil,
      "SELECT k, max_by(v, CASE WHEN w > 0 THEN struct(t) END) f FROM tie_src GROUP BY k"    -> aggregate,
      "SELECT k, collect_list(v) l FROM tie_src GROUP BY k"                                  -> aggregate,
      "SELECT k, array_sort(collect_list(v)) l FROM tie_src GROUP BY k"                      -> Nil,
      "SELECT k, v, first(v) f FROM tie_src GROUP BY k, v"                                   -> Nil,
      "SELECT k, percentile_approx(w, 0.5) p FROM tie_src GROUP BY k"                        -> aggregate,
      "SELECT k, percentile(w, 0.5) p FROM tie_src GROUP BY k"                               -> Nil,
      "SELECT k, t, v, w, first(v) f FROM tie_src GROUP BY k, t, v, w"                       -> Nil
    ).foreach { case (query, expected) => withClue(query)(codes(query) shouldBe expected) }
  }

  it("flags a limit whose cutoff can fall within ties and names the columns that break them") {
    val tied = findings("SELECT k, t FROM tie_src ORDER BY t DESC LIMIT 1")
    tied.map(_.code) shouldBe Seq(TieOrder.LimitCode)
    tied.head.message should include("ORDER BY t DESC, k.")
    codes("SELECT k, t FROM tie_src ORDER BY t DESC, k LIMIT 1") shouldBe Nil
  }

  it("suggests the shortest valid tiebreak verbatim and names columns no ORDER BY can sort") {
    findings(latest("")).head.message should include("ORDER BY t DESC, v, w.")
    findings("SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC) rn FROM tie_wide").head.message should
      include("ORDER BY t DESC, struct(*).")
    val keyed = findings(
      "SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY w) rn FROM (SELECT k, t AS d, MAX(w) AS w FROM tie_src GROUP BY k, t)"
    )
    keyed.head.message should include("ORDER BY w, d.")
    findings("SELECT k, max_by(v, t) f FROM tie_src GROUP BY k").head.message should
      include("Rank by struct(t, v) instead of t, and add FILTER (WHERE t IS NOT NULL) to keep skipping the rows")
    val filtered = findings("SELECT k, min_by(v, t) FILTER (WHERE w > 0) f FROM tie_src GROUP BY k").head.message
    filtered should include("FILTER (WHERE (w > ")
    filtered should include(" AND t IS NOT NULL)")
    findings("SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t) rn FROM tie_words").head.message should
      include("ORDER BY t, `Group`.")
    findings(
      "SELECT k, region, instance, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC) rn FROM tie_maps"
    ).head.message should include("ORDER BY t DESC, region, instance.")
    val maps = findings("SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC) rn FROM tie_maps")
    maps.map(_.code) shouldBe Seq(TieOrder.WindowCode)
    maps.head.message should include("ORDER BY can't sort (m MAP<STRING, INT>)")
  }

  it("doesn't let a NULL-extended row fix the columns of a side an outer join extends") {
    // b is unique on z, so z fixes b's columns on its own rows, but not on the NULLs a join adds for it.
    val right = "(SELECT t AS z, MAX(k) AS x, MAX(w) AS w FROM tie_src GROUP BY t)"
    val extended = (join: String, order: String) =>
      s"SELECT g, z, w, ROW_NUMBER() OVER (PARTITION BY g ORDER BY $order) AS rn FROM (" +
        s"SELECT a.t AS g, b.x, b.z, b.w FROM tie_src a $join $right b ON a.k = b.x)"
    // A joined row whose z is NULL ties with a NULL-extended row of the same g, and their w can differ.
    codes(extended("LEFT JOIN", "z")) shouldBe Seq(TieOrder.WindowCode)
    codes(extended("FULL JOIN", "z")) shouldBe Seq(TieOrder.WindowCode)
    // Every row of an inner join is b's own, and a joined row never holds NULL in x, which the join compares.
    codes(extended("JOIN", "z")) shouldBe Nil
    codes(extended("LEFT JOIN", "x, z")) shouldBe Nil
    // A full join also adds NULLs for its left side, which tie with a left row whose own k is NULL.
    val left = "(SELECT k, MAX(v) AS m FROM tie_src GROUP BY k)"
    val numbered = (join: String) =>
      s"SELECT k, m, ROW_NUMBER() OVER (ORDER BY k) AS rn FROM (SELECT a.k, a.m FROM $left a $join tie_wide b " +
        "ON a.k = b.k)"
    codes(numbered("FULL JOIN")) shouldBe Seq(TieOrder.WindowCode)
    codes(numbered("LEFT JOIN")) shouldBe Nil
  }

  private def keyed(query: String): Seq[Set[String]] = TieOrder.outputKeys(spark, plan(query)).map(_.toSet)

  it("keeps a UNION ALL's key when its branches can't share a key value, and claims none when they can") {
    def unknown(filter: String) =
      s"SELECT v, MAX(t) AS t FROM tie_src $filter GROUP BY v UNION ALL SELECT 'Unknown' AS v, -1 AS t"
    keyed(unknown("WHERE v <> 'Unknown'")) should contain(Set("v"))
    keyed(unknown("WHERE v NOT IN ('Unknown', 'n/a')")) should contain(Set("v"))
    keyed(unknown("")) shouldBe empty
    // A column that holds a different constant in each branch completes a key.
    val tagged = "SELECT 'a' AS src, k FROM (SELECT DISTINCT k FROM tie_src) UNION ALL " +
      "SELECT 'b' AS src, k FROM (SELECT DISTINCT k FROM tie_wide)"
    keyed(tagged) should contain(Set("src", "k"))
    keyed(tagged.replace("'b' AS src", "'a' AS src")) shouldBe empty
    // A key compares NULLs as equal: a NULL member is apart only from rows that can't be NULL.
    val member = " UNION ALL SELECT CAST(NULL AS INT) AS k"
    keyed("SELECT DISTINCT k FROM tie_src WHERE k IS NOT NULL" + member) should contain(Set("k"))
    keyed("SELECT DISTINCT k FROM tie_src" + member) shouldBe empty
  }

  it("keys a SEQUENCE exploded over at most one row by its element, and POSEXPLODE by its position") {
    val bounds = "(SELECT MIN(k) AS lo, MAX(k) AS hi, DATE'2026-12-01' AS d0 FROM tie_src)"
    keyed(s"SELECT EXPLODE(SEQUENCE(lo, hi)) AS n FROM $bounds") should contain(Set("n"))
    keyed(s"SELECT EXPLODE(SEQUENCE(d0, DATE_ADD(d0, hi), INTERVAL 1 DAY)) AS d FROM $bounds") should
      contain(Set("d"))
    keyed(s"SELECT EXPLODE(SEQUENCE(d0, DATE_ADD(d0, hi), INTERVAL 1 MONTH)) AS d FROM $bounds") should
      contain(Set("d"))
    keyed(s"SELECT POSEXPLODE(ARRAY(lo, lo, hi)) AS (p, n) FROM $bounds") shouldBe Seq(Set("p"))
    keyed(s"SELECT EXPLODE(ARRAY('a', 'b')) AS c FROM $bounds") should contain(Set("c"))
    // Over more rows, with a step whose month and days can cancel, or over a repeated value, elements can repeat.
    keyed("SELECT EXPLODE(SEQUENCE(1, k)) AS n FROM tie_src") shouldBe empty
    keyed(s"SELECT EXPLODE(SEQUENCE(d0, DATE_ADD(d0, hi), make_interval(0, 1, 0, -30))) AS d FROM $bounds") shouldBe
      empty
    keyed(s"SELECT EXPLODE(ARRAY('a', 'a')) AS c FROM $bounds") shouldBe empty
  }

  it("keeps a DISTINCT input's key, a GROUP BY fixed through a keyed join, a join to one row and VALUES columns") {
    keyed("SELECT DISTINCT k, m, c FROM (SELECT k, MAX(v) AS m, COUNT(*) AS c FROM tie_src GROUP BY k)") should
      contain(Set("k"))
    keyed("SELECT DISTINCT k, v FROM tie_src") shouldBe Seq(Set("k", "v"))
    val grouped = (side: String) =>
      s"SELECT s.k, p.region, s.v, COUNT(*) AS n FROM tie_src s JOIN $side p ON s.k = p.k GROUP BY s.k, p.region, s.v"
    keyed(grouped("(SELECT k, MAX(region) AS region FROM tie_wide GROUP BY k)")) shouldBe Seq(Set("k", "v"))
    keyed(grouped("tie_wide")) shouldBe Seq(Set("k", "region", "v"))
    keyed(
      "SELECT * FROM (SELECT k, MAX(t) AS t FROM tie_src GROUP BY k) a CROSS JOIN (SELECT MAX(w) AS m FROM tie_src)"
    ) should contain(Set("k"))
    keyed("SELECT * FROM (SELECT k, MAX(t) AS t FROM tie_src GROUP BY k) a CROSS JOIN tie_wide") shouldBe empty
    keyed("SELECT * FROM VALUES ('a', 1), ('b', 1) AS l(c, n)") shouldBe Seq(Set("c"))
    // Unique only in pairs, each of which a cross join keeps beside the other side's key.
    val pairs = "VALUES ('a', 'x', 1), ('a', 'y', 2), ('b', 'x', 2) AS l(c, d, n)"
    keyed(s"SELECT * FROM $pairs").map(_.size).distinct shouldBe Seq(2)
    keyed(s"SELECT * FROM $pairs CROSS JOIN (SELECT EXPLODE(SEQUENCE(1, 3)) AS e)") should
      contain allOf (Set("c", "d", "e"), Set("c", "n", "e"), Set("d", "n", "e"))
    keyed("SELECT * FROM VALUES ('a', 'x'), ('a', 'x') AS l(c, d)") shouldBe empty
  }

  it("keeps a CTE's keys at its references when the definition is too large to inline (#371)") {
    val query = "WITH g AS (SELECT k, MAX(t) AS t FROM tie_src GROUP BY k) " +
      "SELECT g.k, g.t, ROW_NUMBER() OVER (PARTITION BY g.t ORDER BY g.k) AS rn FROM g"
    TieOrder.withInlineLimit(1) {
      TieOrder.inline(plan(query)).collectFirst { case ref: CTERelationRef => ref } should not be empty
      codes(query) shouldBe Nil
      keyed(query) should contain(Set("k"))
    }
  }

  it("keeps in a key what tells apart DOUBLE values that grouping, joins and sorting tie (#561)") {
    // Grouping puts 0.0 and -0.0 of w together, and CAST(w AS STRING) keeps them apart.
    val texts = "SELECT w, CAST(w AS STRING) AS s FROM tie_src GROUP BY w, CAST(w AS STRING)"
    keyed(texts) shouldBe Seq(Set("w", "s"))
    keyed("SELECT DISTINCT w, CAST(w AS STRING) AS s FROM tie_src") shouldBe Seq(Set("w", "s"))
    keyed(
      "SELECT p, CAST(p.w AS STRING) AS s FROM (SELECT struct(w) AS p FROM tie_src) GROUP BY p, CAST(p.w AS STRING)"
    ) shouldBe Seq(Set("p", "s"))
    // Arithmetic, rounding and numeric casts give equal values equal results, as any function does over an INT.
    keyed(
      "SELECT w, w * 2 AS x, ROUND(w, 1) AS r, CAST(w AS INT) AS i FROM tie_src " +
        "GROUP BY w, w * 2, ROUND(w, 1), CAST(w AS INT)"
    ) shouldBe Seq(Set("w"))
    keyed("SELECT k, CAST(k AS STRING) AS s FROM tie_src GROUP BY k, CAST(k AS STRING)") shouldBe Seq(Set("k"))
    val tied = findings(s"SELECT ROW_NUMBER() OVER (ORDER BY w) AS rn, w, s FROM ($texts)")
    tied.map(_.code) shouldBe Seq(TieOrder.WindowCode)
    tied.head.message should include("ORDER BY w, s.")
    codes(s"SELECT ROW_NUMBER() OVER (ORDER BY w, s) AS rn, w, s FROM ($texts)") shouldBe Nil
    // A join to those groups on w can match a row twice.
    codes(
      "SELECT a.k, b.s, ROW_NUMBER() OVER (ORDER BY a.k) AS rn FROM " +
        s"(SELECT k, MAX(w) AS w FROM tie_src GROUP BY k) a JOIN ($texts) b ON a.w = b.w"
    ) shouldBe Seq(TieOrder.WindowCode)
    // Where the window's own SELECT computes the text, only ordering by it breaks the tie.
    val beside = "SELECT w, CAST(w AS STRING) AS s, ROW_NUMBER() OVER (ORDER BY w) AS rn FROM tie_src"
    findings(beside).map(_.message).mkString should include("ORDER BY w, CAST(w AS STRING).")
    codes(beside.replace("ORDER BY w)", "ORDER BY w, CAST(w AS STRING))")) shouldBe Nil
    codes(beside.replace("CAST(w AS STRING)", "w * 2")) shouldBe Nil
    // On Spark 4, a case-insensitive collation ties strings that their bytes keep apart.
    if (spark.version.startsWith("4."))
      keyed(
        "SELECT c, CAST(c AS BINARY) AS b FROM (SELECT v COLLATE UTF8_LCASE AS c FROM tie_src) " +
          "GROUP BY c, CAST(c AS BINARY)"
      ) shouldBe Seq(Set("c", "b"))
  }

  it("orders a value that tells apart tied DOUBLEs only by itself, and accepts the ones its ties fix (#561)") {
    val window    = Seq(TieOrder.WindowCode)
    val aggregate = Seq(TieOrder.AggregateCode)
    Seq(
      // LEAST returns the first of its inputs that compare equal, so the same row can sort by '0.0' and show '-0.0'.
      "SELECT CAST(LEAST(w, 0D) AS STRING) AS s, ROW_NUMBER() OVER (ORDER BY CAST(LEAST(0D, w) AS STRING)) AS rn " +
        "FROM tie_src" -> window,
      // The constants 0.0 and -0.0 compare equal, and floating-point sums regrouped can differ.
      "SELECT CAST(IF(w > 0D, -0D, w) AS STRING) AS s, " +
        "ROW_NUMBER() OVER (ORDER BY CAST(IF(w > 0D, 0D, w) AS STRING)) AS rn FROM tie_src" -> window,
      "SELECT CAST(CASE WHEN w > 0D THEN -0D ELSE w END AS STRING) AS s, " +
        "ROW_NUMBER() OVER (ORDER BY CAST(CASE WHEN w > 0D THEN 0D ELSE w END AS STRING)) AS rn FROM tie_src" -> window,
      "SELECT CAST(w + (1E20D + -1E20D) AS STRING) AS s, " +
        "ROW_NUMBER() OVER (ORDER BY CAST((w + 1E20D) + -1E20D AS STRING)) AS rn FROM tie_src" -> window,
      "SELECT w, named_struct('s', CAST(w AS STRING)) AS p, " +
        "ROW_NUMBER() OVER (ORDER BY w, named_struct('s', CAST(w AS STRING))) AS rn FROM tie_src" -> Nil,
      // Every tie reads the one row of b that its key k identifies.
      "SELECT a.k, a.t, CAST(b.w AS STRING) AS s, ROW_NUMBER() OVER (PARTITION BY a.k ORDER BY a.t) AS rn " +
        "FROM tie_src a JOIN (SELECT k, CAST(MIN(t) AS DOUBLE) AS w FROM tie_src GROUP BY k) b ON a.k = b.k" -> Nil,
      "SELECT w, EXP(w) AS e, w IN (0D, 1D) AS z, ROW_NUMBER() OVER (ORDER BY w) AS rn FROM tie_src"         -> Nil,
      "SELECT k, max_by(CAST(w AS STRING), w) AS f FROM tie_src GROUP BY k" -> aggregate,
      "SELECT k, max_by(CAST(LEAST(w, 0D) AS STRING), CAST(LEAST(0D, w) AS STRING)) AS f FROM tie_src " +
        "GROUP BY k"                                                                   -> aggregate,
      "SELECT k, max_by(w * 2, w) AS f FROM tie_src GROUP BY k"                        -> Nil,
      "SELECT k, max_by(concat(lower(v), '!'), lower(v)) AS f FROM tie_src GROUP BY k" -> Nil,
      // Spark 4 reads NULLIF's argument through a reference to it, which the argument's own value fixes.
      "SELECT k, COALESCE(NULLIF(v, ''), 'Unknown') || ' (' || k || ')' AS label, " +
        "ROW_NUMBER() OVER (ORDER BY k, struct(*)) AS rn FROM tie_src" -> Nil,
      // A lambda's variable takes the array's elements: an INT's are fixed, a DOUBLE's only compare equal.
      "SELECT k, TRANSFORM(ARRAY(k), x -> x + 1) AS a, ROW_NUMBER() OVER (ORDER BY k) AS rn FROM tie_src" -> Nil,
      "SELECT w, TRANSFORM(ARRAY(w), x -> CAST(x AS STRING)) AS a, ROW_NUMBER() OVER (ORDER BY w) AS rn " +
        "FROM tie_src" -> window,
      "SELECT w, TRANSFORM(ARRAY(1), i -> TRANSFORM(ARRAY(w), x -> CAST(x AS STRING))) AS a, " +
        "ROW_NUMBER() OVER (ORDER BY w) AS rn FROM tie_src" -> window,
      // An accumulator or a map key can take a value that only compares equal after its start.
      "SELECT w, AGGREGATE(ARRAY(1), 0D, (a, x) -> w, a -> CAST(a AS STRING)) AS g, " +
        "ROW_NUMBER() OVER (ORDER BY w) AS rn FROM tie_src" -> window,
      "SELECT w, TRANSFORM_KEYS(MAP(1, 'a', 2, 'b'), (k, v) -> IF(k = 1, w, 0D)) AS m, " +
        "ROW_NUMBER() OVER (ORDER BY w) AS rn FROM tie_src"                                      -> window,
      "SELECT NULLIF(v, '') AS n, ROW_NUMBER() OVER (ORDER BY NULLIF(v, '')) AS rn FROM tie_src" -> Nil
    ).foreach { case (query, expected) => withClue(query)(codes(query) shouldBe expected) }
    findings("SELECT k, max_by(CAST(w AS STRING), w) AS f FROM tie_src GROUP BY k").head.message should
      include("Rank by struct(w, CAST(w AS STRING)) instead of w")
    findings(
      "SELECT a.w, CAST(a.w AS STRING) AS s, ROW_NUMBER() OVER (ORDER BY a.w) AS rn " +
        "FROM tie_src a JOIN tie_src b ON a.k = b.k"
    ).head.message should include("Append CAST(a.w AS STRING) to its ORDER BY")
    // A collated constant's bytes match, so ordering by the same bytes fixes them.
    if (spark.version.startsWith("4."))
      codes(
        "SELECT CAST(CONCAT(c, 'a') AS BINARY) AS b, ROW_NUMBER() OVER (ORDER BY CAST(CONCAT(c, 'a') AS BINARY)) " +
          "AS rn FROM (SELECT v COLLATE UTF8_LCASE AS c FROM tie_src)"
      ) shouldBe Nil
  }
}
