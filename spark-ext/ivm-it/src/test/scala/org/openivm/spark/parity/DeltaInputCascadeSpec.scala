package org.openivm.spark.parity

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.CommandConcurrencyInjection
import org.openivm.spark.common.{MvCatalog, RetainedDeltaRows, StagingCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class DeltaInputCascadeSpec extends IvmParitySpecBase("delta-input-cascade") with InterceptMode {
  it("propagates a sign-only log rewrite through a strict string projection and its child") {
    val src    = "dic_zero_src"
    val parent = "dic_zero_text"
    val child  = "dic_zero_counts"
    sql(s"CREATE TABLE $src (x DOUBLE) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors'='false')")
    sql(s"INSERT INTO $src VALUES (0D),(0D),(NULL)")
    val projection = s"SELECT CAST(x AS STRING) AS label FROM $src"
    sql(
      s"CREATE MATERIALIZED VIEW $parent REFRESH POLICY INCREMENTAL STRICT AS $projection WITH ('changeFeedMode'='log')"
    )
    sql(
      s"CREATE MATERIALIZED VIEW $child REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT label, COUNT(*) AS n FROM $parent GROUP BY label"
    )
    sql(s"UPDATE $src SET x = -x WHERE x IS NOT NULL")
    refreshMv(parent)
    refreshMv(child)
    assertMvCorrect(parent, projection)
    assertMvCorrect(child, "SELECT * FROM VALUES ('-0.0',2L),(NULL,1L) AS t(label,n)")
  }

  it("keeps a raw log subscription out of DML staging while publishing signed changes to a legacy child") {
    val src    = "dic_raw"
    val parent = "dic_parent"
    val child  = "dic_child"
    sql(s"CREATE TABLE $src (id INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1),(1),(2)")
    sql(
      s"CREATE MATERIALIZED VIEW $parent REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT id FROM $src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    )
    sql(
      s"CREATE MATERIALIZED VIEW $child REFRESH POLICY INCREMENTAL STRICT AS SELECT id, COUNT(*) AS n FROM $parent GROUP BY id"
    )
    sql(s"DELETE FROM $src WHERE id=1")
    sql(s"INSERT INTO $src VALUES (2)")
    refreshMv(parent)
    refreshMv(child)
    assertMvCorrect(child, "SELECT * FROM VALUES (1,2L),(2,2L) AS t(id,n)")
    sql(s"INSERT OVERWRITE TABLE $src VALUES (3),(3)")
    refreshMv(parent)
    refreshMv(child)
    assertMvCorrect(child, "SELECT 3 AS id, 2L AS n")
    StagingCatalog.ledger(spark, s"default.$src") shouldBe None
  }

  it("does not stage the same signed append twice when recovery sees a newer compacted parent") {
    val src    = "dic_retry_src"
    val parent = "dic_retry_parent"
    val child  = "dic_retry_child"
    sql(s"CREATE TABLE $src (id INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1)")
    sql(
      s"CREATE MATERIALIZED VIEW $parent REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT id FROM $src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    )
    sql(
      s"CREATE MATERIALIZED VIEW $child REFRESH POLICY INCREMENTAL STRICT AS SELECT id, COUNT(*) AS n FROM $parent GROUP BY id"
    )
    val before  = MvCatalog.lookup(spark, TableIdentifier(parent)).get
    val source  = MvCatalog.lookup(spark, TableIdentifier(child)).get.sourceTables.head
    def pending = StagingCatalog.collectFor(spark, child, Seq(source)).map(_.stagingPath)
    sql(s"INSERT INTO $src VALUES (1),(2)")
    var intent = Option.empty[String]
    CommandConcurrencyInjection.withBeforeRefreshFinalize {
      intent = RetainedDeltaRows.pending(spark, parent)
    } {
      refreshMv(parent)
    }
    val staged = pending
    staged.size shouldBe 1
    val written = mvDataVersion(parent)
    // Restore only the parent shard to the cut before finalize; the separate staging shard was published.
    MvCatalog.upsert(spark, before)
    RetainedDeltaRows.prepare(spark, parent, intent.get)
    sql(s"OPTIMIZE delta.`${before.location}`").collect()
    val compacted = mvDataVersion(parent)
    compacted should be > written
    refreshMv(parent)
    mvDataVersion(parent) shouldBe compacted
    pending shouldBe staged
    StagingCatalog.ledger(spark, source).get.version shouldBe compacted
    refreshMv(child)
    assertMvCorrect(child, s"SELECT id, COUNT(*) AS n FROM $src GROUP BY id")
  }
}
