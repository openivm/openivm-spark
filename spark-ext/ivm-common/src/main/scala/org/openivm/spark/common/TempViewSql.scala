package org.openivm.spark.common

import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.slf4j.LoggerFactory

import scala.util.control.NonFatal

/** Executes generated SQL while keeping SQL-text temp views over qualified table names usable.
  *
  * Spark analyzes a SQL-text temp view body again at each use, in a view context that prefixes a
  * name whose first part is not a registered catalog with the catalog captured at creation. A
  * default catalog that resolves `lakehouse.schema.table` while reporting the session catalog name
  * then sends that name to the session catalog, which accepts only single-part namespaces, although
  * top-level statements resolve it. A view whose body resolves at top level but not in view context
  * is rebound to the top-level analysis of the same body. Other views keep their SQL text.
  */
object TempViewSql {
  private val log = LoggerFactory.getLogger(getClass)

  /** Remove only a private name; its owner releases any persisted rows separately. */
  private[spark] def dropPrivateView(spark: SparkSession, name: String): Boolean =
    spark.sessionState.catalog.dropTempView(name)

  // Unrolled possessive loops match iteratively; `(?:[^`]|``)+` recurses per character and overflows on long SQL.
  private val NamePart = """`[^`]*+(?:``[^`]*+)*+`"""
  private val CreateTempView =
    ("""(?is)\s*CREATE\s+OR\s+REPLACE\s+TEMP(?:ORARY)?\s+VIEW\s+(""" + NamePart + """|\w+)\s+AS\s+(.+)""").r
  private val ThreePartName = s"$NamePart\\s*\\.\\s*$NamePart\\s*\\.\\s*$NamePart".r

  private val LowShuffleMerge = "spark.microsoft.delta.merge.lowShuffle.enabled"

  private[spark] def withSafeMerge[A](spark: SparkSession)(execute: => A): A = spark.conf.synchronized {
    val previous = spark.sessionState.conf.getAllConfs.get(LowShuffleMerge)
    spark.conf.set(LowShuffleMerge, "false")
    try execute
    finally previous.fold(spark.conf.unset(LowShuffleMerge))(spark.conf.set(LowShuffleMerge, _))
  }

  def execute(spark: SparkSession, statement: String): DataFrame = {
    val result =
      if (SparkRefreshRewriter.isMergeStatement(statement)) withSafeMerge(spark)(spark.sql(statement))
      else spark.sql(statement)
    statement match {
      case CreateTempView(view, body) if referencesThreePartName(body) =>
        rebindUnresolvableView(spark, view, body)
      case _ =>
    }
    result
  }

  private[common] def referencesThreePartName(sql: String): Boolean = ThreePartName.findFirstIn(sql).nonEmpty

  private def rebindUnresolvableView(spark: SparkSession, view: String, body: String): Unit =
    try spark.table(view).queryExecution.assertAnalyzed()
    catch {
      case viewError: AnalysisException =>
        try {
          spark.sql(body).createOrReplaceTempView(view)
          log.info(s"[openivm-mv] rebound temp view $view to its top-level analysis (${viewError.getMessage})")
        } catch {
          case NonFatal(topLevelError) =>
            log.debug(s"[openivm-mv] temp view $view does not resolve at top level", topLevelError)
        }
    }
}
