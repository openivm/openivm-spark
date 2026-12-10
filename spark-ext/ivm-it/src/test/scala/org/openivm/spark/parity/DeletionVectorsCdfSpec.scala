package org.openivm.spark.parity

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.Row
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.parity.base.CdfMode

/** CDF-mode entry point for [[DeletionVectorsScenarios]]. */
class DeletionVectorsCdfSpec extends DeletionVectorsScenarios with CdfMode {
  it("preserves strict downstream CDF with and without persistent deletion vectors") {
    sql("CREATE TABLE dv_chain_src(id INT, name STRING) USING DELTA")
    sql("INSERT INTO dv_chain_src VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Carol'), (3, 'Carol')")
    val query    = "SELECT id, name FROM dv_chain_src"
    val variants = Seq(true -> "dv_chain_on", false -> "dv_chain_off")
    variants.foreach { case (_, parent) =>
      sql(s"CREATE MATERIALIZED VIEW $parent REFRESH POLICY INCREMENTAL STRICT AS $query")
      sql(
        s"CREATE MATERIALIZED VIEW ${parent}_child REFRESH POLICY INCREMENTAL STRICT AS " +
          s"SELECT id, UPPER(name) AS name FROM $parent"
      )
      deletionVectorsProperty(parent) should contain("true")
    }

    sql("INSERT INTO dv_chain_src VALUES (4, 'Dave')")
    sql("UPDATE dv_chain_src SET name = 'Alicia' WHERE id = 1")
    sql("DELETE FROM dv_chain_src WHERE id = 2")

    val keys     = Seq("merge", "delete", "update").map(op => s"spark.databricks.delta.$op.deletionVectors.persistent")
    val previous = keys.map(key => key -> spark.conf.getOption(key))
    try
      variants.foreach { case (persistent, parent) =>
        keys.foreach(spark.conf.set(_, persistent.toString))
        val path   = mvDataLocation(parent)
        val before = mvDataVersion(parent)
        refreshMv(parent)
        refreshMv(s"${parent}_child")
        assertMvCorrect(parent, query)
        assertMvCorrect(s"${parent}_child", s"SELECT id, UPPER(name) AS name FROM ($query)")

        val files = DeltaLog.forTable(spark, new Path(path)).update().allFiles
        files.collect().exists(_.deletionVector != null) shouldBe persistent
        val changes = sql(
          s"SELECT id, name, IF(_change_type IN ('delete', 'update_preimage'), -1, 1) AS sign " +
            s"FROM table_changes_by_path('$path', ${before + 1}, ${mvDataVersion(parent)})"
        )
        changes.collect().toSeq should contain theSameElementsAs
          Seq(Row(1, "Alice", -1), Row(2, "Bob", -1), Row(1, "Alicia", 1), Row(4, "Dave", 1))
      }
    finally
      previous.foreach {
        case (key, Some(value)) => spark.conf.set(key, value)
        case (key, None)        => spark.conf.unset(key)
      }
  }
}
