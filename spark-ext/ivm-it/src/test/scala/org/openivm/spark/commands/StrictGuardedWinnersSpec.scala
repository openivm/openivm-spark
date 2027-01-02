package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StrictGuardedWinnersSpec extends IvmParitySpecBase("strict-guarded-winners") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private def picker(value: String, guard: String = "take", rank: String = "t", fn: String = "MAX_BY"): String =
    s"$fn($value, CASE WHEN $guard THEN $rank END)"

  it("selects both guarded values from one maximum-ranked qualifying row through refresh and replay") {
    val source = "sgw_pairs"
    val name   = "sgw_pairs_mv"
    sql(s"CREATE TABLE $source (k INT,t INT,take BOOLEAN,x STRING,y STRING) USING DELTA")
    sql(
      s"INSERT INTO $source VALUES (1,1,true,'a','z'),(1,1,true,'z','a'),(1,2,false,'q','q')," +
        "(2,null,true,'z','z'),(2,3,null,'x','x'),(3,2,true,null,'a'),(3,2,true,null,'b')"
    )
    val body        = s"SELECT k,${picker("x")} x,${picker("y")} y FROM $source GROUP BY k"
    val declaration = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $name REFRESH POLICY INCREMENTAL STRICT AS $body"
    val explain     = sql("EXPLAIN " + declaration).head().getAs[String]("explain")
    explain should include("\"eligible\":true")
    explain should include("completed_grouped_orders")
    sql(declaration)
    def expected(x: String, y: String) =
      s"SELECT * FROM VALUES (1,'$x','$y'),(2,null,null),(3,null,'b') v(k,x,y)"
    assertMvCorrect(name, expected("z", "a"))
    sql(s"INSERT INTO $source VALUES (1,2,true,'b','c'),(1,2,true,'c',null),(1,null,true,'z','z')")
    sql(s"REFRESH MATERIALIZED VIEW $name")
    assertMvCorrect(name, "SELECT * FROM VALUES (1,'c',null),(2,null,null),(3,null,'b') v(k,x,y)")
    sql(s"DELETE FROM $source WHERE k=1 AND t=2 AND take")
    sql(s"REFRESH MATERIALIZED VIEW $name FULL")
    assertMvCorrect(name, expected("z", "a"))
    sql(declaration).head().getAs[String]("outcome") shouldBe "create_already_exists"
  }

  it("leaves distinct guards, ranks, directions and lossy values out of the shared order") {
    val source = "sgw_refusal"
    sql(s"CREATE TABLE $source (k INT,t INT,u INT,take BOOLEAN,x STRING,y STRING,f DOUBLE) USING DELTA")
    for (other <- Seq(picker("y", "NOT take"), picker("y", rank = "u"), picker("y", fn = "MIN_BY"), picker("f"))) {
      val body = s"SELECT k,${picker("x")} a,$other b FROM $source GROUP BY k"
      withClue(other) {
        StrictWindowOrder.complete(spark, body, RefreshPolicy.IncrementalStrict) shouldBe body
        TieOrder.findings(spark, sql(body).queryExecution.analyzed).map(_.code) should contain(TieOrder.AggregateCode)
      }
    }
  }
}
