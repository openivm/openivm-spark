package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.MvCatalog

class AnyRowsLimitEligibilitySpec extends AnyRowsLimitFixture("any-rows-limit-eligibility") {
  it("refuses unordered LIMIT by default; explaining an opt-in never opens the source payload") {
    val src  = new Source("arle_explain")
    val view = "arle_explain_mv"
    src.append("(1,NULL,true),(2,2,true)")
    val statement = s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS ${src.body(src.ref)} LIMIT 1"
    val ordinary  = spark.newSession()
    ordinary.conf.unset(gate)
    intercept[AnalysisException](ordinary.sql(statement).collect()).getMessage should include(TieOrder.LimitCode)
    val row = src.withoutPayload { sql(s"EXPLAIN $statement").head() }
    new ObjectMapper().readTree(row.getAs[String]("explain")).path("eligible").asBoolean() shouldBe true
    spark.catalog.tableExists(view) shouldBe false
    MvCatalog.lookupReadOnly(spark, TableIdentifier(view)) shouldBe None
  }

  it("keeps STRICT guards on each unproved LIMIT shape and never registers a refused view") {
    val src = new Source("arle_refusals")
    src.append("(1,1,true),(2,1,true),(3,8,true)")
    val r = src.ref
    Seq(
      "sort"       -> s"SELECT id,v FROM $r ORDER BY v LIMIT 1",
      "nested"     -> s"SELECT v FROM (SELECT id,v FROM $r LIMIT 1) s WHERE id > 0",
      "cte"        -> s"WITH s AS (SELECT id,v FROM $r LIMIT 1) SELECT v FROM s LIMIT 1",
      "subquery"   -> s"SELECT id FROM $r WHERE v IN (SELECT v FROM $r) LIMIT 1",
      "join"       -> s"SELECT a.id FROM $r a JOIN $r b ON a.v = b.v LIMIT 1",
      "aggregate"  -> s"SELECT v, COUNT(*) AS n FROM $r GROUP BY v LIMIT 1",
      "window"     -> s"SELECT v, ROW_NUMBER() OVER (PARTITION BY v ORDER BY id) AS rn FROM $r LIMIT 1",
      "projection" -> s"SELECT rand() AS v FROM $r LIMIT 1",
      "predicate"  -> s"SELECT v FROM $r WHERE rand() > 0.5 LIMIT 1",
      "offset"     -> s"SELECT v FROM $r LIMIT 1 OFFSET 1"
    ).foreach { case (shape, body) =>
      val view = s"arle_refused_$shape"
      withClue(shape) {
        val detail = intercept[AnalysisException](create(view, body)).getMessage
        detail should include("MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE")
        spark.catalog.tableExists(view) shouldBe false
        MvCatalog.lookupReadOnly(spark, TableIdentifier(view)) shouldBe None
      }
    }
  }

  it("preserves the unlimited bag and the exact winners of an existing totally ordered Top-K") {
    val src = new Source("arle_controls")
    src.append("(1,5,true),(2,5,true),(3,NULL,true),(4,2,true)")
    val unlimited = src.body(src.ref)
    val ordered   = s"SELECT id,v,live FROM ${src.ref} ORDER BY v DESC, id, live LIMIT 2"
    create("arle_all_mv", unlimited)
    create("arle_ordered_mv", ordered)
    def checkControls(): Unit = {
      assertMvCorrect("arle_all_mv", unlimited)
      assertMvCorrect("arle_ordered_mv", ordered)
    }
    checkControls()
    src.append("(5,20,true),(6,16,true)")
    refreshMv("arle_all_mv")
    refreshMv("arle_ordered_mv")
    checkControls()
  }
}
