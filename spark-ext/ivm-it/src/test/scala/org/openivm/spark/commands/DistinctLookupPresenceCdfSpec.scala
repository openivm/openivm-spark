package org.openivm.spark.commands

import org.openivm.spark.common.CdfChangeBatch
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class DistinctLookupPresenceCdfSpec extends IvmParitySpecBase("lookup-count-demand") with CdfMode {
  it("rejects duplicate delivery when the stored result consumes the lookup count") {
    sql("CREATE TABLE count_demand_facts (k BIGINT) USING DELTA")
    sql("CREATE TABLE count_demand_lookup (k BIGINT) USING DELTA")
    sql("INSERT INTO count_demand_facts VALUES (1), (2)")
    sql("INSERT INTO count_demand_lookup VALUES (1)")
    sql("INSERT INTO count_demand_lookup VALUES (1)")
    val batch = Map("count_demand_lookup" -> CdfChangeBatch("count_demand_lookup", 1, 2))
    val from = """FROM count_demand_facts f LEFT JOIN (
                 |  SELECT k, COUNT(*) AS n FROM count_demand_lookup WHERE k IS NOT NULL GROUP BY k
                 |) d ON f.k = d.k""".stripMargin
    def proof(query: String): Either[String, Unit] =
      DistinctLookupPresence.proveUnchangedLookups(spark, sql(query).queryExecution.analyzed, batch)

    proof(s"SELECT f.k, d.k AS member $from") shouldBe Right(())
    proof(s"SELECT f.k, d.n $from") shouldBe Left("lookup_membership_or_counts_changed")
    proof(s"SELECT f.k $from WHERE d.n = 1") shouldBe Left("lookup_membership_or_counts_changed")
    proof(s"SELECT f.k $from AND d.n = 1") shouldBe Left("lookup_membership_or_counts_changed")
  }
}
