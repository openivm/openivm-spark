package org.openivm.spark.common

/** Managed runtimes may update patch releases and numeric vendor builds within one Spark line. */
private[spark] object SparkRelease {
  private val VendorBuild = """^(\d+\.\d+)\.\d+(?:[.-]\d+)*$""".r

  def apply(version: String): String = version match {
    case VendorBuild(release) => release
    case _                    => version
  }
}
