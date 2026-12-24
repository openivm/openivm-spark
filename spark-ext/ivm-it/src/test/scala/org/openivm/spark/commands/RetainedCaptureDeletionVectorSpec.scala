package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog

/** [[RetainedCaptureSpec]] over Fabric's table defaults, where DML marks rows with deletion vectors in place. */
class RetainedCaptureDeletionVectorSpec extends RetainedCaptureSpec {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ RetainedCaptureSpec.FabricTables

  it("ran those cases over files that DELETE and UPDATE marked with deletion vectors") {
    Seq("rcap_init_src", "rcap_tail_src").foreach { src =>
      val marked = DeltaLog.forTable(spark, TableIdentifier(src)).update().allFiles.where("deletionVector IS NOT NULL")
      withClue(s"$src: ")(marked.count() should be > 0L)
    }
  }
}
