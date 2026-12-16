package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.internal.SQLConf

/** Every SQL setting of a session, defaulted or set, as persisted-state digests hash it. */
private[spark] object SqlSettingsDigestInput {

  // Spark marks a SQLConf loaded before it finishes registering optional Hive defaults.
  // Complete registration on a private instance during object initialization, without caching values.
  new SQLConf().getAllDefinedConfs

  private val Unset     = "unset"
  private val SetPrefix = "set:"

  private def raw(spark: SparkSession): Map[String, String] = {
    val conf    = spark.sessionState.conf
    val defined = conf.getAllDefinedConfs.map(entry => entry._1 -> entry._2).toMap
    defined ++ conf.getAllConfs
  }

  /** How [[apply]] sees the projection-candidate limit right now: absent from the digest input, or its
    * value. The limit is an internal Spark setting, so it is absent until a caller sets it.
    */
  def limitMarker(spark: SparkSession): String =
    raw(spark).get(FeatureGate.ProjectionCandidateLimitSparkKey).fold(Unset)(SetPrefix + _)

  /** A [[limitMarker]] as a plain value for telemetry: the inherited value, or `unset`. */
  def markerValue(marker: String): String = marker.stripPrefix(SetPrefix)

  /** The settings of `spark`, with the projection-candidate cap a REFRESH clone injected replaced by the
    * state it inherited (see [[limitMarker]]), so a digest taken under the cap equals the one taken without it.
    */
  def apply(spark: SparkSession): Map[String, String] = {
    val all = raw(spark)
    val key = FeatureGate.ProjectionCandidateLimitSparkKey
    all.get(FeatureGate.ProjectionCandidateLimitInheritedKey) match {
      case Some(Unset)                        => all - key
      case Some(m) if m.startsWith(SetPrefix) => all.updated(key, m.stripPrefix(SetPrefix))
      case _                                  => all
    }
  }
}
