package org.openivm.spark.common

import org.apache.spark.SparkConf
import org.slf4j.LoggerFactory

/** SQL settings scoped to IVM refresh sessions.
  *
  * `spark.openivm.refresh.sqlConf.<spark.sql key>=<value>` is inert for ordinary queries. A refresh
  * applies it only to its own isolated session, so batch SQL and the caller's session keep their
  * pinned settings. [[Defaults]] apply to every refresh session unless overridden that way.
  */
object RefreshSqlConf {
  val Prefix = "spark.openivm.refresh.sqlConf."

  private val log = LoggerFactory.getLogger(getClass)

  /** Generated refresh plans alias wide projections many times over; Spark's default limit of 100
    * output-expression candidates makes AliasAwareOutputExpression planning dominate their runtime.
    */
  val Defaults: Map[String, String] = Map("spark.sql.optimizer.expressionProjectionCandidateLimit" -> "1")

  def overrides(conf: SparkConf): Map[String, String] =
    Defaults ++ conf.getAllWithPrefix(Prefix).iterator.filter(_._1.startsWith("spark.sql.")).toMap

  def logEffective(values: Iterable[(String, String)]): Unit =
    if (values.nonEmpty)
      log.info("OpenIVM refresh SQL conf effective: " + values.toSeq.sorted.map { case (k, v) => s"$k=$v" }.mkString(", "))
}
