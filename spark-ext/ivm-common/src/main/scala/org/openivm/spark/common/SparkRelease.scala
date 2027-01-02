package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan

/** Managed runtimes may update patch releases and numeric vendor builds within one Spark line. */
private[spark] object SparkRelease {
  private val VendorBuild = """^(\d+\.\d+)\.\d+(?:[.-]\d+)*$""".r

  /** The release whose state for `plan` stays valid: the exact version when the plan reads it. */
  def of(spark: SparkSession, plan: LogicalPlan): String =
    if (SqlSettingsDigestInput.readVersion(spark, Seq(plan)).isEmpty) apply(spark.version) else spark.version

  def apply(version: String): String = version match {
    case VendorBuild(release) => release
    case _                    => version
  }
}
