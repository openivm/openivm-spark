package org.openivm.spark.commands

import org.openivm.spark.common.StatementSnapshots
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A statement resolves a table it already resolved as Spark resolves a second mention of it, by a key that does not
  * hold a read's options. A change-feed read in a view's or a CTE's body neither stands in for a plain read of its
  * table nor has one stand in for it, whichever the statement reads first.
  */
class StatementRelationOptionsSpec extends IvmParitySpecBase("statement-relation-options") with CdfMode {

  // A table at version 2 with rows 1 and 2, its change data feed on: version 2 inserted 2.
  private def table(name: String): Unit = {
    assume(!org.apache.spark.SPARK_VERSION.startsWith("3."), "Spark 3.5 SQL has no relation options")
    sql(s"CREATE TABLE $name (k INT) USING DELTA")
    sql(s"INSERT INTO $name VALUES (1)")
    sql(s"INSERT INTO $name VALUES (2)")
  }

  private def plain(name: String): Seq[Int] =
    StatementSnapshots.table(spark, name).collect().map(_.getInt(0)).sorted.toSeq

  private def changes(query: String): Seq[(Int, String)] =
    StatementSnapshots.frame(spark, query).collect().map(r => r.getInt(0) -> r.getString(1)).toSeq

  it("keeps a view's change feed and a plain read of its table apart, in either order") {
    table("sro_feed")
    spark.sql(
      "CREATE VIEW sro_feed_v AS SELECT k, _change_type FROM sro_feed " +
        "WITH ('readChangeFeed'='true', 'startingVersion'='2')"
    )
    val view = "SELECT k, _change_type FROM sro_feed_v"
    StatementSnapshots {
      changes(view) shouldBe Seq(2 -> "insert")
      plain("sro_feed") shouldBe Seq(1, 2)
    }
    StatementSnapshots {
      plain("sro_feed") shouldBe Seq(1, 2)
      changes(view) shouldBe Seq(2 -> "insert")
    }
  }

  it("keeps a CTE's change feed and a plain read of its table apart, in either order") {
    table("sro_cte")
    val cte =
      "WITH c AS (SELECT k, _change_type FROM sro_cte WITH ('readChangeFeed'='true', 'startingVersion'='2')) " +
        "SELECT k, _change_type FROM c"
    StatementSnapshots {
      changes(cte) shouldBe Seq(2 -> "insert")
      plain("sro_cte") shouldBe Seq(1, 2)
    }
    StatementSnapshots {
      plain("sro_cte") shouldBe Seq(1, 2)
      changes(cte) shouldBe Seq(2 -> "insert")
    }
  }
}
