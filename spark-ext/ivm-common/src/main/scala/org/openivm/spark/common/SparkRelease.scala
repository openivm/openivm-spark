package org.openivm.spark.common

/** Numeric vendor build suffixes do not change the Apache SQL release contract. */
private[spark] object SparkRelease {
  private val VendorBuild = """^(\d+\.\d+\.\d+)(?:\.\d+)+$""".r

  def apply(version: String): String = version match {
    case VendorBuild(release) => release
    case _                    => version
  }
}
