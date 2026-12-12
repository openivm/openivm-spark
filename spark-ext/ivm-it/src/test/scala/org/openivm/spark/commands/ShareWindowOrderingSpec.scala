package org.openivm.spark.commands

import org.openivm.spark.optimizer.ShareWindowOrdering
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ShareWindowOrderingSpec extends IvmParitySpecBase("share-window-ordering") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map("spark.sql.shuffle.partitions" -> "1")

  private val statement = """
    SELECT k, d, v, LAG(v) OVER (PARTITION BY k ORDER BY d) AS previous
    FROM (
      SELECT k,d,v,ROW_NUMBER() OVER (PARTITION BY k,d ORDER BY score DESC) AS rn
      FROM daily_input
    ) WHERE rn=1
  """

  it("keeps top-one selection before the coarser window, including nulls and tied scores") {
    sql("""CREATE TABLE daily_input USING DELTA AS
          |SELECT * FROM VALUES (1,1,1,'a'),(1,1,1,'b'),(1,1,0,'c'),
          |(1,2,3,'d'),(1,NULL,3,'e'),(NULL,1,NULL,'f'),(NULL,2,2,'g')
          |AS t(k,d,score,v)""".stripMargin)
    for (adaptive <- Seq(false, true)) {
      spark.conf.set("spark.sql.adaptive.enabled", adaptive)
      val frame   = spark.sql(statement)
      val updated = ShareWindowOrdering(frame)
      assert(
        updated ne frame,
        frame.queryExecution.optimizedPlan.toString + " partitions=" + spark.sessionState.conf.numShufflePartitions
      )
      assert(updated.schema == frame.schema)
      assert(updated.collect().toSet == frame.collect().toSet)
      assert(updated.count() == 5L)
      assert(updated.queryExecution.executedPlan.toString.contains("Coalesce 1"))
    }
  }

  it("does not collapse parallel shuffles or change other rank or sort specifications") {
    sql("DROP TABLE IF EXISTS daily_input")
    sql("CREATE TABLE daily_input USING DELTA AS SELECT id k, id d, id score, id v FROM range(30)")
    for (
      text <- Seq(
        statement.replace("rn=1", "rn=2"),
        statement.replace("ORDER BY d)", "ORDER BY d DESC)"),
        statement.replace("ROW_NUMBER()", "RANK()"),
        statement.replace("PARTITION BY k,d", "PARTITION BY k,score")
      )
    ) {
      val frame = spark.sql(text)
      assert(ShareWindowOrdering(frame) eq frame)
    }
    spark.conf.set("spark.sql.shuffle.partitions", 3)
    val parallel = spark.sql(statement)
    assert(ShareWindowOrdering(parallel) eq parallel)
  }
}
