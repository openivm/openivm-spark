package org.openivm.spark.commands

import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class LeftJoinLookupDomainSpec extends IvmParitySpecBase("left-join-lookup-domain") with CdfMode {
  it("retains duplicate matches and falls back when the keys exceed the byte budget") {
    def query(fact: String) = s"""SELECT f.k, a.value, b.value AS other
        |FROM ($fact) f
        |LEFT JOIN (SELECT CAST(id % 100000 AS STRING) AS k, id AS value FROM range(100003)) a ON f.k = a.k
        |LEFT JOIN (SELECT CAST(id % 70000 AS STRING) AS k, id AS value FROM range(100001)) b ON f.k = b.k""".stripMargin
    val original          = sql(query("SELECT * FROM VALUES ('1'), ('1'), ('2'), (NULL) AS facts(k)"))
    val (pruned, lookups) = LeftJoinLookupDomain.prune(spark, original.queryExecution.analyzed).toOption.get
    lookups shouldBe 2
    original.exceptAll(pruned).take(1) shouldBe empty
    pruned.exceptAll(original).take(1) shouldBe empty

    val oversized = sql(query("SELECT repeat('🧪', 100) AS k UNION ALL SELECT '1'"))
    LeftJoinLookupDomain.prune(spark, oversized.queryExecution.analyzed) shouldBe Left("key_width")
    val many = sql(query("SELECT CAST(id AS STRING) AS k FROM range(50000)"))
    LeftJoinLookupDomain.prune(spark, many.queryExecution.analyzed) shouldBe Left("key_budget")
  }
}
