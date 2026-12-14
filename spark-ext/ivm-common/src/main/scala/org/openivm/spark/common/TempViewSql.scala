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

  private val CreateTempView =
    """(?is)\s*CREATE\s+OR\s+REPLACE\s+TEMP(?:ORARY)?\s+VIEW\s+(`(?:[^`]|``)+`|\w+)\s+AS\s+(.+)""".r
  private val NamePart      = "`(?:[^`]|``)+`"
  private val ThreePartName = s"$NamePart\\s*\\.\\s*$NamePart\\s*\\.\\s*$NamePart".r

  def execute(spark: SparkSession, statement: String): DataFrame = {
    val result = spark.sql(statement)
    statement match {
      case CreateTempView(view, body) if ThreePartName.findFirstIn(body).nonEmpty =>
        rebindUnresolvableView(spark, view, body)
      case _ =>
    }
    result
  }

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
