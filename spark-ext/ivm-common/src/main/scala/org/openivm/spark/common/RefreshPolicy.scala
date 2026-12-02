package org.openivm.spark.common

sealed abstract class RefreshPolicy(val sql: String) extends Serializable

object RefreshPolicy {
  case object Auto              extends RefreshPolicy("AUTO")
  case object Full              extends RefreshPolicy("FULL")
  case object Incremental       extends RefreshPolicy("INCREMENTAL")
  case object IncrementalStrict extends RefreshPolicy("INCREMENTAL STRICT")

  private val bySql = Seq(Auto, Full, Incremental, IncrementalStrict).map(p => p.sql -> p).toMap

  def fromSql(value: String): RefreshPolicy =
    bySql.getOrElse(
      value.toUpperCase(java.util.Locale.ROOT),
      throw new IllegalArgumentException(s"Unknown refresh policy: $value")
    )
}
