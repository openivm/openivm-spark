package org.openivm.spark.commands

import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ResourceDayRepairCdfSpec extends IvmParitySpecBase("resource-day-scope") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.deltaInputs.skipChangeCommits.databases" -> "rd_inputs",
    "spark.openivm.delta.enableDeletionVectors"             -> "true"
  )

  it("repairs changed resource-days and all matches of changed customers in the same commit") {
    sql("CREATE DATABASE rd_inputs")
    val props = "USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    val facts = Seq("rd_inputs.inventory", "rd_inputs.billing")
    facts.foreach { f =>
      sql(s"CREATE TABLE $f(owner INT, day INT, resource INT, amount INT) $props")
      sql(
        s"INSERT INTO $f SELECT cast(id div 6 as int), cast(id div 3 % 2 as int), cast(id % 3 as int), 10 FROM range(12)"
      )
    }
    sql(s"CREATE TABLE rd_inputs.customers(owner INT, customer INT, segment INT) $props")
    sql("INSERT INTO rd_inputs.customers VALUES (0,1,0),(0,2,0),(1,1,0),(1,2,0)")
    val body = """WITH inv AS (
        | SELECT owner, day, resource, MAX(amount) AS amount FROM
        | (SELECT *, COUNT(*) OVER (PARTITION BY owner) AS n FROM rd_inputs.inventory)
        | WHERE n > 0 GROUP BY owner, day, resource
        |), bill AS (SELECT owner, day, resource, MAX(amount) AS amount FROM rd_inputs.billing GROUP BY owner, day, resource),
        | keys AS (SELECT owner, day, resource FROM inv UNION SELECT owner, day, resource FROM bill),
        | cust AS (SELECT owner, customer, MAX(segment) AS segment FROM rd_inputs.customers GROUP BY owner, customer)
        |SELECT k.*, i.amount AS inventory, b.amount AS billing, c.customer, c.segment FROM keys k
        |LEFT JOIN inv i USING (owner, day, resource) LEFT JOIN bill b USING (owner, day, resource)
        |LEFT JOIN cust c ON k.owner = c.owner""".stripMargin
    val mv = "rd_scope"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $body")
    def check(replacements: Long): Unit = {
      val before = mvDataVersion(mv)
      refreshMv(mv)
      val after = mvDataVersion(mv)
      after shouldBe before + 1
      assertMvCorrect(mv, body)
      val changes = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", after)
        .option("endingVersion", after)
        .load(mvDataLocation(mv))
      changes.where("_change_type = 'insert'").count() shouldBe replacements
      changes.where("_change_type = 'delete'").count() shouldBe replacements
    }
    sql("INSERT INTO rd_inputs.inventory VALUES (0,1,2,20)")
    check(2)
    sql("INSERT INTO rd_inputs.customers VALUES (1,1,1)")
    check(12)
    sql("INSERT INTO rd_inputs.inventory VALUES (0,0,0,30),(1,0,0,30)")
    sql("INSERT INTO rd_inputs.customers VALUES (1,2,2)")
    check(14)

    // Owner 0 now has eight inventory rows. Crossing this threshold changes *all* its days.
    val sensitive = body.replace("WHERE n > 0", "WHERE n > 8")
    sql(s"CREATE MATERIALIZED VIEW rd_threshold REFRESH POLICY INCREMENTAL STRICT AS $sensitive")
    sql("INSERT INTO rd_inputs.inventory VALUES (0,1,2,40)")
    refreshMv("rd_threshold")
    assertMvCorrect("rd_threshold", sensitive)
  }
}
