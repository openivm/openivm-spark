package org.openivm.spark.commands

import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CountedMergeBoundsSpec extends IvmParitySpecBase("counted-merge-bounds") with CdfMode {
  it("rejects invalid signed changes atomically even without ANSI overflow checks") {
    val ansi  = spark.conf.get("spark.sql.ansi.enabled")
    val count = DistinctPresence.CountColumn
    spark.conf.set("spark.sql.ansi.enabled", false)
    try {
      sql(s"CREATE TABLE counted_items (k INT, $count BIGINT) USING DELTA")
      sql(s"INSERT INTO counted_items VALUES (1, 1L), (2, ${Long.MaxValue}L), (NULL, 2L)")
      val before = sql("SELECT * FROM counted_items").collect().toSet
      val merge  = DistinctPresence.mergeDeltas("counted_items", "changed_items", Seq("k"))
      for ((key, weight) <- Seq((1, "-2"), (2, "1"), (3, "-1"), (1, "NULL"), (3, "9223372036854775808"))) {
        sql(s"""CREATE OR REPLACE TEMP VIEW changed_items AS
               |SELECT $key AS k, CAST($weight AS DECIMAL(38,0)) AS $count
               |UNION ALL SELECT CAST(NULL AS INT), CAST(-2 AS DECIMAL(38,0))""".stripMargin)
        val err = intercept[Exception](sql(merge).collect())
        Iterator
          .iterate[Throwable](err)(_.getCause)
          .takeWhile(_ != null)
          .exists(t =>
            Option(t.getMessage).exists(_.contains("Invalid count in signed DISTINCT projection"))
          ) shouldBe true
        sql("SELECT * FROM counted_items").collect().toSet shouldBe before
      }
    } finally spark.conf.set("spark.sql.ansi.enabled", ansi)
  }
}
