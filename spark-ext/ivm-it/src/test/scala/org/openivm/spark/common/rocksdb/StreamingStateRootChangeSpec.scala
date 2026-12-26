package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.Path
import org.openivm.spark.common.{FeatureGate, StreamingDependencyCatalog}

import java.io.File

class StreamingStateRootChangeSpec extends StreamingDependencySpecBase("streaming-state-root-change") {
  private val WitnessDirectory = "_openivm-streaming-children-v1"

  private def remote: File = new File(warehouseDir, "remote")

  it("resumes a stream chain exactly from its native checkpoints when its state-sync root is empty") {
    sql("CREATE TABLE ssrc_source USING DELTA AS SELECT id FROM range(0, 5)")
    val parent = "CREATE STREAMING TABLE ssrc_parent AS SELECT id FROM STREAM ssrc_source"
    val child  = "CREATE STREAMING TABLE ssrc_child AS SELECT id FROM STREAM ssrc_parent"
    runStream(parent)
    runStream(child)
    val parentIdentity = target("ssrc_parent").identity
    val childIdentity  = target("ssrc_child").identity

    // A new application whose state-sync root holds nothing, as after its home lakehouse changed.
    restore()
    deleteDir(remote)
    sql("INSERT INTO ssrc_source SELECT id FROM range(5, 9)")
    runStream(parent)
    runStream(child)

    assertMvCorrect("ssrc_parent", "SELECT id FROM range(0, 9)")
    assertMvCorrect("ssrc_child", "SELECT id FROM range(0, 9)")
    StreamingDependencyCatalog.lookup(spark, parentIdentity).map(_.identity) shouldBe Some(parentIdentity)
    StreamingDependencyCatalog.lookup(spark, childIdentity).map(_.sources.map(_.parentIdentity)) shouldBe
      Some(Seq(parentIdentity))

    // The rebuilt records survive the next application.
    restore()
    sql("INSERT INTO ssrc_source SELECT id FROM range(9, 12)")
    runStream(parent)
    runStream(child)
    assertMvCorrect("ssrc_child", "SELECT id FROM range(0, 12)")
  }

  it("keeps the stream records it does not maintain exactly as they were") {
    sql("CREATE TABLE ssrc_kept_source USING DELTA AS SELECT id FROM range(0, 3)")
    runStream("CREATE STREAMING TABLE ssrc_kept_parent AS SELECT id FROM STREAM ssrc_kept_source")
    runStream("CREATE STREAMING TABLE ssrc_kept_child AS SELECT id FROM STREAM ssrc_kept_parent")
    val kept = Seq("ssrc_kept_parent", "ssrc_kept_child").map(name => target(name).identity)
    def records = kept.map(identity =>
      StreamingDependencyCatalog.lookup(spark, identity).map(StreamingDependencyCatalog.targetJson)
    )
    def children = StreamingDependencyCatalog.directChildren(spark, kept.head).map(_.identity)
    val before   = records
    before.flatten should have size 2
    children shouldBe Seq(kept(1))

    // Another application maintains only its own stream, then publishes the shared tree.
    restore()
    sql("CREATE TABLE ssrc_own_source USING DELTA AS SELECT id FROM range(0, 4)")
    val own = "CREATE STREAMING TABLE ssrc_own AS SELECT id FROM STREAM ssrc_own_source"
    runStream(own)
    sql("INSERT INTO ssrc_own_source SELECT id FROM range(4, 6)")
    runStream(own)
    restore()
    records shouldBe before
    children shouldBe Seq(kept(1))
    assertMvCorrect("ssrc_own", "SELECT id FROM range(0, 6)")
    assertMvCorrect("ssrc_kept_child", "SELECT id FROM range(0, 3)")
  }

  it("refuses a child before its source registers again, and resumes it once the source has run") {
    sql("CREATE TABLE ssrc_first_source USING DELTA AS SELECT id FROM range(0, 4)")
    val parent = "CREATE STREAMING TABLE ssrc_first_parent AS SELECT id FROM STREAM ssrc_first_source"
    val child  = "CREATE STREAMING TABLE ssrc_first_child AS SELECT id FROM STREAM ssrc_first_parent"
    runStream(parent)
    runStream(child)
    val childIdentity = target("ssrc_first_child").identity

    restore()
    deleteDir(remote)
    sql("INSERT INTO ssrc_first_source SELECT id FROM range(4, 7)")
    val refused = intercept[Exception](sql(child).collect())
    val messages =
      Iterator.iterate[Throwable](refused)(_.getCause).takeWhile(_ != null).flatMap(e => Option(e.getMessage))
    messages.exists(_.contains("run CREATE STREAMING TABLE for that source first")) shouldBe true
    spark.streams.active shouldBe empty
    StreamingDependencyCatalog.lookup(spark, childIdentity) shouldBe empty
    assertMvCorrect("ssrc_first_child", "SELECT id FROM range(0, 4)")

    runStream(parent)
    runStream(child)
    assertMvCorrect("ssrc_first_child", "SELECT id FROM range(0, 7)")
  }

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
