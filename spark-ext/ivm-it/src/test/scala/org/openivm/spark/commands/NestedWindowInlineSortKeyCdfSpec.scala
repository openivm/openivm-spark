package org.openivm.spark.commands

/** Fabric's Spark keeps a computed window sort key, such as an appended struct(*), in the window rather than below it
  * ([[InlineWindowSortKeys]]). Every nested-window view must create, refresh and refuse as it does with Spark's own
  * analyzer.
  */
class NestedWindowInlineSortKeyCdfSpec extends NestedWindowRefreshCdfSpec {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf + ("spark.sql.extensions" -> Seq(
      "io.delta.sql.DeltaSparkSessionExtension",
      "org.openivm.spark.OpenIvmSparkExtensions",
      classOf[InlineWindowSortKeysExtension].getName
    ).mkString(","))
}
