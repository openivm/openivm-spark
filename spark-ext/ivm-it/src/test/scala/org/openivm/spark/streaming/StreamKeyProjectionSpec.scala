package org.openivm.spark.streaming

import org.apache.spark.sql.catalyst.plans.logical.{Generate, Project}
import org.openivm.spark.optimizer.StreamKeyProjection
import org.scalatest.funspec.AnyFunSpec

class StreamKeyProjectionSpec extends AnyFunSpec with StreamingSqlTestSupport {
  private val base = "CASE WHEN part IS NULL THEN NULL WHEN part = '' THEN 'empty' ELSE trim(part) END"
  private def clean(value: String): String =
    s"regexp_replace(CASE WHEN ($value) RLIKE '^/' THEN lower(regexp_extract(($value), '^/(.*)', 1)) ELSE trim(($value)) END, '/+$$', '')"
  private def present(body: String): String =
    s"CASE WHEN ($base) IS NULL THEN false ELSE ($body) IS NOT NULL END"

  it("only removes a string null test for a total chain on that same input") {
    val source = "skp_filters"
    createDeltaSource(source, "id INT, part STRING, other STRING")
    val rule               = new StreamKeyProjection(spark)
    val raw                = spark.readStream.table(source)
    def plan(body: String) = raw.filter(present(body)).queryExecution.analyzed
    val guarded            = plan(clean(base))
    val checked            = rule(guarded)
    assert(checked != guarded && checked.resolved && checked.output == guarded.output)
    assert(!checked.toString.contains("regexp_replace") && rule(checked) == checked)
    val batch = spark.table(source).filter(present(clean(base))).queryExecution.analyzed
    assert(rule(batch) == batch)
    Seq(
      "regexp_replace((" + base + "), other, '')",
      clean(base).replace("'^/(.*)', 1", "'^/(.*)', 2"),
      clean(base).replace("'/+$'", "'['"),
      clean(base).replace("lower(", "concat(other, "),
      "regexp_replace((" + base + "), 'x', '$2')"
    ).foreach { body =>
      val unsafe = plan(body)
      assert(rule(unsafe) == unsafe, body)
    }
  }

  it("carries a computed key through pruned nested generators and preserves duplicates and nulls on resume") {
    val source = "skp_events"
    val target = "skp_rows"
    createDeltaSource(source, "id INT, part STRING, groups ARRAY<ARRAY<INT>>")
    val df = spark.readStream.table(source).filter(present(clean(base)))
    val exploded = df
      .selectExpr("id", "part", "explode(groups) AS members")
      .selectExpr("id", "part", "explode_outer(members) AS item")
      .selectExpr("id", "item", base + " AS v")
      .selectExpr("id", "item", "xxhash64(CASE WHEN v IS NULL THEN NULL ELSE " + clean("v") + " END) AS k")
      .queryExecution
      .analyzed
    val gens = exploded.collect { case g: Generate => g }
    val g1   = gens.last.copy(unrequiredChildIndex = Seq(2))
    val g2   = gens.head.copy(child = g1, unrequiredChildIndex = Seq(2))
    val p    = exploded.asInstanceOf[Project]
    // The pre-CBO batch sees typed NULLs after Catalyst folds the cast.
    val pruned = org.apache.spark.sql.catalyst.optimizer.ConstantFolding(
      p.copy(child = p.child.asInstanceOf[Project].copy(child = g2))
    )
    assert(pruned.resolved)
    val rule      = new StreamKeyProjection(spark)
    val rewritten = rule(pruned)
    assert(rewritten.resolved && rewritten.output == pruned.output)
    assert(rewritten.collect { case g: Generate => g.unrequiredChildIndex }.head == Seq(3), rewritten.treeString)
    assert(rule(rewritten) == rewritten)

    val key = "xxhash64(CASE WHEN (" + base + ") IS NULL THEN NULL ELSE " + clean(base) + " END)"
    def query(input: String): String =
      s"""SELECT id, item, $key AS k FROM $input
         |LATERAL VIEW explode(groups) a AS members
         |LATERAL VIEW OUTER explode(members) b AS item
         |WHERE ${present(clean(base))}""".stripMargin
    val ddl = s"CREATE STREAMING TABLE $target OPTIONS ('trigger' = 'availableNow') AS " + query("STREAM " + source)
    insertRows(source, "(1, '/A/', array(array(1, 1), array(2))), (2, NULL, array(array(3))), (3, 'empty', array())")
    val first = createStreamingSqlToCompletion(ddl).status
    assertFramesBagEqual(spark.table(target), spark.sql(query(source)))
    insertRows(source, "(4, ' β/', array(array(4), array())), (5, '', array(array(NULL, 5)))")
    createStreamingSqlToCompletion(ddl).status.queryId shouldBe first.queryId
    assertFramesBagEqual(spark.table(target), spark.sql(query(source)))
  }
}
