package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.Path
import org.openivm.spark.common.FeatureGate

import java.io.File

class StreamingLegacyWitnessAdoptionSpec extends StreamingDependencySpecBase("streaming-legacy-witness-adoption") {
  private val WitnessDirectory = "_openivm-streaming-children-v1"

  private def remote: File = new File(warehouseDir, "remote")

  it("adopts a source without a dependency witness only under the legacy attestation") {
    sql("CREATE TABLE ssrc_legacy_source USING DELTA AS SELECT id FROM range(0, 3)")
    val parent = "CREATE STREAMING TABLE ssrc_legacy_parent AS SELECT id FROM STREAM ssrc_legacy_source"
    val child  = "CREATE STREAMING TABLE ssrc_legacy_child AS SELECT id FROM STREAM ssrc_legacy_parent"
    runStream(parent)
    runStream(child)
    val witness = new File(new Path(target("ssrc_legacy_parent").dataPath).toUri.getPath, WitnessDirectory)
    def markers = Option(witness.list()).toSeq.flatten.filterNot(_.startsWith("."))
    markers should have size 2

    // A source that a release before dependency witnesses wrote, in an application whose state-sync root is empty.
    restore()
    deleteDir(remote)
    deleteDir(witness)
    sql("INSERT INTO ssrc_legacy_source SELECT id FROM range(3, 5)")
    runStream(parent)
    val view = "CREATE MATERIALIZED VIEW ssrc_legacy_view AS SELECT id FROM ssrc_legacy_parent"
    Seq(child, view).foreach { statement =>
      val refused = intercept[Exception](sql(statement).collect())
      val messages =
        Iterator.iterate[Throwable](refused)(_.getCause).takeWhile(_ != null).flatMap(e => Option(e.getMessage)).toSeq
      messages.exists(_.contains("missing generation witness")) shouldBe true
      messages.exists(_.contains(s"set ${FeatureGate.StreamingAdoptLegacyCheckpointsKey}=true")) shouldBe true
    }
    spark.streams.active shouldBe empty

    // Readers register again under the attestation, and the first adopts the source.
    spark.conf.set(FeatureGate.StreamingAdoptLegacyCheckpointsKey, "true")
    try {
      sql(view).collect()
      runStream(child)
    } finally spark.conf.unset(FeatureGate.StreamingAdoptLegacyCheckpointsKey)
    markers should have size 3
    assertMvCorrect("ssrc_legacy_view", "SELECT id FROM range(0, 5)")
    assertMvCorrect("ssrc_legacy_child", "SELECT id FROM range(0, 5)")

    // Adopted once: later applications need no attestation.
    restore()
    sql("INSERT INTO ssrc_legacy_source SELECT id FROM range(5, 7)")
    runStream(parent)
    runStream(child)
    sql("REFRESH MATERIALIZED VIEW ssrc_legacy_view").collect()
    assertMvCorrect("ssrc_legacy_view", "SELECT id FROM range(0, 7)")
    assertMvCorrect("ssrc_legacy_child", "SELECT id FROM range(0, 7)")
  }
}
