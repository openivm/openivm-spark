package org.openivm.spark.commands

import org.openivm.spark.common.SparkRefreshRewriter.LeftJoinRepairSource
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class LeftJoinOverwriteKeysSpec extends IvmParitySpecBase("left-join-overwrite-keys") with CdfMode {
  it("keeps only changed preserved keys after an overwrite, including a signed-zero change") {
    sql("CREATE TABLE events (id INT, severity INT, score DOUBLE) USING DELTA")
    sql("CREATE TABLE severity (id INT, priority STRING) USING DELTA")
    sql("CREATE MATERIALIZED VIEW event_stage REFRESH POLICY FULL AS SELECT * FROM events")
    sql("""CREATE TEMP VIEW openivm_delta_event_stage AS
          |SELECT * FROM VALUES
          |  (1, 1, CAST('0.0' AS DOUBLE), -1), (1, 1, CAST('-0.0' AS DOUBLE), 1),
          |  (2, 1, 0D, -1), (2, 1, 0D, 1), (3, 1, NULL, -1), (3, 1, NULL, 1)
          |AS changes(id, severity, score, openivm_multiplicity)""".stripMargin)
    val query = """SELECT e.id, e.score, s.priority
          |FROM event_stage e LEFT JOIN severity s ON COALESCE(e.severity, 0) = s.id""".stripMargin
    val sources  = Seq("default.event_stage", "default.severity")
    val compiled = LeftJoinRepairSource("", None, "openivm_affected")
    val repair = NestedLeftJoinAffectedKeys.derive(spark, query, sources, Set(sources.head), compiled, isCdf = true).get
    repair.targetKey shouldBe "id"
    repair.keys.collect().toSeq.map(_.getInt(0)) shouldBe Seq(1)
  }
}
