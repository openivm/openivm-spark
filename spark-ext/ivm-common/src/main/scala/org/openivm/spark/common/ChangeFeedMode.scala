package org.openivm.spark.common

import org.apache.spark.SparkConf
import org.apache.spark.sql.{AnalysisException, SparkSession}

sealed trait ChangeFeedMode {
  def value: String
}

object ChangeFeedMode {

  case object Intercept extends ChangeFeedMode { val value = "intercept" }
  case object Cdf       extends ChangeFeedMode { val value = "cdf"       }

  val Default: ChangeFeedMode = Intercept

  def parse(raw: String): ChangeFeedMode = raw.trim.toLowerCase(java.util.Locale.ROOT) match {
    case Intercept.value | "" => Intercept
    case Cdf.value            => Cdf
    case other =>
      throw new AnalysisException(
        "INVALID_CONF_VALUE.UNSUPPORTED",
        Map(
          "confName"  -> FeatureGate.ChangeFeedModeKey,
          "confValue" -> other,
          "supported" -> s"${Intercept.value}, ${Cdf.value}"
        )
      )
  }

  def fromConf(conf: SparkConf): ChangeFeedMode =
    parse(conf.get(FeatureGate.ChangeFeedModeKey, Default.value))

  /** The [[FeatureGate.ChangeFeedModeKey]] setting, else `cdf` on OneLake and [[Default]] elsewhere. Writers outside
    * a session bypass DML interception, which on OneLake would miss their changes; no intercept deployment runs there.
    */
  def fromSession(spark: SparkSession): ChangeFeedMode =
    spark.sparkContext.getConf
      .getOption(FeatureGate.ChangeFeedModeKey)
      .map(parse)
      .getOrElse(if (LakehouseRoots.onOneLake(spark.sparkContext)) Cdf else Default)
}
