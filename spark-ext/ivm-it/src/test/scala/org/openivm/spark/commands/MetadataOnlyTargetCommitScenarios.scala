package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** A commit of metadata alone on a view's own Delta table changes none of its rows. ALTER TABLE ... ADD CONSTRAINT and
  * DROP CONSTRAINT, turning deletion vectors off or back on, and a protocol upgrade that only adds support for later
  * writes, are proven maintenance: the view stays incremental. A metadata change the proof cannot accept, such as
  * support for a new reader feature, is refused with a typed error that names how to recover, and that recovery works.
  */
abstract class MetadataOnlyTargetCommitScenarios extends IvmParitySpecBase("metadata-only-target-commit") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def body(src: String): String = s"SELECT k, SUM(v) AS s, COUNT(*) AS n FROM $src GROUP BY k"

  // A filtered projection stores its rows in the table its name resolves to, not behind a view.
  private def projection(src: String): String = s"SELECT k, v FROM $src WHERE v > 0"

  private def meta(mv: String): MvMetadata = MvCatalog.lookupStored(spark, TableIdentifier(mv)).get

  private def target(mv: String): String = s"delta.`${meta(mv).location}`"

  private def guarded(mv: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def create(mv: String, query: String => String = body): String = {
    val src = s"${mv}_src"
    sql(s"CREATE TABLE $src (k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES ('a', 1), ('a', 2), ('b', 3)")
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') AS ${query(src)}"
    )
    src
  }

  // Each statement on the view's own table, then a source write the next refresh applies incrementally. A refresh with
  // nothing to apply proves and publishes a `published` change first; a refresh with the write to apply proves the
  // others before applying it.
  private def staysIncremental(mv: String, src: String, query: String => String = body)(
      changes: (String, Boolean)*
  ): Unit =
    changes.zipWithIndex.foreach { case ((statement, published), index) =>
      withClue(s"$statement: ") {
        val before = meta(mv).lastVersion
        spark.sql(statement.replace("{table}", target(mv))).collect()
        val end = mvDataVersion(mv)
        end should be > before
        if (published) {
          guarded(mv) shouldBe "no_pending_deltas"
          meta(mv).lastVersion shouldBe end
        }
        sql(s"INSERT INTO $src VALUES ('c', ${index + 4}), ('a', ${index + 7})")
        guarded(mv) shouldBe "incremental_executed"
        meta(mv).lastVersion should be > end
        assertMvCorrect(mv, query(src))
      }
    }

  it("keeps a view incremental across ALTER TABLE ADD CONSTRAINT and DROP CONSTRAINT on its own table") {
    val src = create("motc_constraint")
    staysIncremental("motc_constraint", src)(
      "ALTER TABLE {table} ADD CONSTRAINT motc_positive CHECK (n > 0)" -> true,
      "ALTER TABLE {table} DROP CONSTRAINT motc_positive"              -> false,
      "ALTER TABLE {table} ADD CONSTRAINT motc_counted CHECK (n >= 1)" -> false
    )
  }

  it("keeps a view incremental across a protocol upgrade that only adds support for later writes") {
    val src = create("motc_protocol")
    staysIncremental("motc_protocol", src)(
      "ALTER TABLE {table} SET TBLPROPERTIES ('delta.feature.checkConstraints'='supported')"    -> true,
      "ALTER TABLE {table} SET TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported')" -> false
    )
  }

  Seq[(String, String => String)](
    "an aggregate stored behind its view" -> body,
    "a filtered projection"               -> projection
  ).zipWithIndex
    .foreach { case ((shape, query), i) =>
      it(s"keeps $shape incremental across turning deletion vectors off and back on on its own table") {
        val mv         = s"motc_vectors_$i"
        val src        = create(mv, query)
        val properties = DeltaLog.forTable(spark, meta(mv).location).update().metadata.configuration
        properties.get("delta.enableDeletionVectors") shouldBe Some("true")
        staysIncremental(mv, src, query)(
          "ALTER TABLE {table} SET TBLPROPERTIES ('delta.enableDeletionVectors'='false')" -> true,
          "ALTER TABLE {table} SET TBLPROPERTIES ('delta.enableDeletionVectors'='true')"  -> false
        )
        sql(s"ALTER TABLE ${target(mv)} SET TBLPROPERTIES ('delta.enableDeletionVectors'='false')")
        sql(s"INSERT INTO $src VALUES ('d', 5)")
        sql(s"REFRESH MATERIALIZED VIEW $mv")
        assertMvCorrect(mv, query(src))
      }
    }

  it("refuses support for a new reader feature on its own table, with a recovery that works") {
    val mv  = "motc_reader"
    val src = create(mv)
    spark.sql(s"ALTER TABLE ${target(mv)} SET TBLPROPERTIES ('delta.feature.timestampNtz'='supported')").collect()
    DeltaLog.forTable(spark, meta(mv).location).update().protocol.readerFeatures.toSeq.flatten should contain(
      "timestampNtz"
    )
    val before  = meta(mv)
    val end     = mvDataVersion(mv)
    val refused = intercept[DeltaInputRefresh.UnprovenTarget](guarded(mv))
    refused.reason shouldBe "target_maintenance_unproven"
    refused.getMessage should startWith("MATERIALIZED_VIEW_TARGET_UNPROVEN: Unproven target maintenance for ")
    refused.getMessage should include(s"version $end of its Delta table (")
    refused.getMessage should include("SET REFRESH POLICY FULL")
    refused.getMessage should include("No source cursor or target rows were advanced")
    refused.getMessage should not include "requirement failed"
    meta(mv) shouldBe before
    mvDataVersion(mv) shouldBe end
    sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY FULL")
    guarded(mv)
    assertMvCorrect(mv, body(src))
    sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY ${before.refreshPolicy.sql}")
    guarded(mv)
    sql(s"UPDATE $src SET v = v + 1 WHERE k = 'b'")
    sql(s"INSERT INTO $src VALUES ('c', 5)")
    guarded(mv) shouldBe "incremental_executed"
    assertMvCorrect(mv, body(src))
  }
}

class MetadataOnlyTargetCommitSpec    extends MetadataOnlyTargetCommitScenarios with InterceptMode
class MetadataOnlyTargetCommitCdfSpec extends MetadataOnlyTargetCommitScenarios with CdfMode
