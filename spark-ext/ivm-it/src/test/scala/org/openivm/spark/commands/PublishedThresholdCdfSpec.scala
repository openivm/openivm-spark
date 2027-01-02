package org.openivm.spark.commands

import org.apache.spark.sql.delta.actions.{AddCDCFile, RemoveFile}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.openivm.spark.common.DeltaTableVersion
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class PublishedThresholdCdfSpec extends IvmParitySpecBase("published-threshold") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.databricks.delta.stats.collect"                    -> "true",
    DeltaSQLConf.DELETION_VECTORS_USE_METADATA_ROW_INDEX.key -> "true",
    DeltaSQLConf.MERGE_USE_PERSISTENT_DELETION_VECTORS.key     -> "true"
  )

  Seq(4, 6).foreach { removed =>
    it(s"keeps exact and skipping reader semantics when deleting $removed of ten published rows") {
      val source = s"pubthreshold_${removed}_src"
      val writer = s"pubthreshold_${removed}_writer"
      val output = s"pubthreshold_${removed}_out"
      val seed   = "SELECT CAST(id AS INT) AS k FROM range(10)"
      sql(s"CREATE TABLE $source USING DELTA AS $seed")
      sql(
        s"CREATE MATERIALIZED VIEW $writer TBLPROPERTIES " +
          s"('openivm.publish.table'='$output','delta.enableChangeDataFeed'='true','delta.enableDeletionVectors'='true') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS SELECT k FROM $source"
      )
      val retained = Seq("fail", "apply").map { policy =>
        val reader = s"pubthreshold_${removed}_$policy"
        sql(
          s"CREATE MATERIALIZED VIEW $reader REFRESH POLICY INCREMENTAL STRICT AS SELECT k FROM $output " +
            "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
        )
        reader -> policy
      }
      val exact = Seq("log", "cdf").map { mode =>
        val reader = s"pubthreshold_${removed}_exact_$mode"
        sql(
          s"CREATE MATERIALIZED VIEW $reader REFRESH POLICY INCREMENTAL STRICT AS SELECT k FROM $output " +
            s"WITH ('changeFeedMode'='$mode','skipChangeCommits'='false')"
        )
        reader
      }
      val log    = DeltaTableVersion.registeredDeltaLogOption(spark, output).get
      val before = log.update()
      sql(s"DELETE FROM $source WHERE k < $removed")
      sql(s"INSERT INTO $source VALUES (20),(21)")
      refreshMv(writer)
      val after              = log.update()
      val (version, actions) = log.getChanges(after.version).next()
      version shouldBe after.version
      actions.exists(_.isInstanceOf[AddCDCFile]) shouldBe (removed < 5)
      if (removed > 5) actions.count(_.isInstanceOf[RemoveFile]).toLong shouldBe before.numOfFiles

      def check(retainedSql: String): Unit = {
        assertMvCorrect(output, s"SELECT k FROM $source")
        retained.foreach { case (reader, policy) =>
          MvCommandHelper.withSessionConf(
            spark,
            Map("spark.openivm.deltaInputs.skipChangeCommits.onReset" -> policy)
          ) {
            refreshMv(reader)
          }
          assertMvCorrect(reader, retainedSql)
        }
        exact.foreach { reader =>
          refreshMv(reader)
          assertMvCorrect(reader, s"SELECT k FROM $source")
        }
      }
      check(seed)
      sql(s"INSERT INTO $source VALUES (30),(30)")
      refreshMv(writer)
      check(s"$seed UNION ALL SELECT * FROM VALUES (30),(30) AS t(k)")
    }
  }
}
