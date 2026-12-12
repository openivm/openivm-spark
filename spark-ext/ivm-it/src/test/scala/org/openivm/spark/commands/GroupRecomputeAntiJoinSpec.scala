package org.openivm.spark.commands

import org.openivm.spark.optimizer.GroupRecomputeAntiJoin
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class GroupRecomputeAntiJoinSpec extends IvmParitySpecBase("group-recompute-anti-join") with CdfMode {
  private val query = """
    WITH events AS (
      SELECT * FROM VALUES (' a ', 'foo', 1), ('a','FOO',1), ('b','z',2), ('b','z',3),
        (NULL,'q',4), ('b',NULL,5) AS v(x,y,g)
    ), grouped AS (
      SELECT MAX(x) x, MAX(y) y FROM events GROUP BY g
    ), other_grouped AS (
      SELECT MAX(x) x, MAX(y) y FROM events GROUP BY g
    ), group_keys AS (
      SELECT DISTINCT x AS xx,y AS yy FROM other_grouped
    ), inventory AS (
      SELECT * FROM VALUES ('a','foo'), ('a','foo'), ('missing','q') AS v(x,y)
    ), known AS (
      SELECT DISTINCT d.xx,d.yy FROM inventory i INNER JOIN group_keys d
      ON COALESCE(LOWER(TRIM(d.xx)), 'missing') = i.x AND LOWER(TRIM(d.yy)) = i.y
    )
    SELECT l.x,l.y FROM grouped l LEFT ANTI JOIN known r ON l.x <=> r.xx AND l.y <=> r.yy
  """

  it("retains duplicate unmatched groups and follows nullable keys through both grouping branches") {
    val baseline = spark.sql(query)
    val updated  = GroupRecomputeAntiJoin(baseline).getOrElse(fail("expected the generated anti join to simplify"))
    assert(updated.schema == baseline.schema)
    assert(updated.exceptAll(baseline).take(1).isEmpty)
    assert(baseline.exceptAll(updated).take(1).isEmpty)
    assert(updated.filter("x='b' AND y='z'").count() == 2)
    assert(updated.filter("x IS NULL").count() == 0)
    assert(updated.filter("x='b' AND y IS NULL").count() == 1)
  }

  it("leaves ordinary equality and differing witness groups on the original plan") {
    val differentInput = query.replace(
      "SELECT MAX(x) x, MAX(y) y FROM events GROUP BY g\n    ), group_keys",
      "SELECT MAX(x) x, MAX(y) y FROM events WHERE x IS NOT NULL GROUP BY g\n    ), group_keys"
    )
    val differentAggregation = query.replace(
      "SELECT MAX(x) x, MAX(y) y FROM events GROUP BY g\n    ), group_keys",
      "SELECT MIN(x) x, MAX(y) y FROM events GROUP BY g\n    ), group_keys"
    )
    for (sql <- Seq(query.replace("<=>", "="), differentInput, differentAggregation)) {
      assert(sql != query)
      assert(GroupRecomputeAntiJoin(spark.sql(sql)).isEmpty)
    }
  }
}
