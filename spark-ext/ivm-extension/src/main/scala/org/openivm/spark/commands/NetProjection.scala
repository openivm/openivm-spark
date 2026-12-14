package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Cast, ReplicateRows}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Generate, LogicalPlan}
import org.apache.spark.sql.functions.{col, coalesce, count, lit, max, min, raise_error, sum, when}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.LongType
import org.openivm.spark.common.DeltaCommitClassifier

import scala.util.control.NonFatal

/** Consolidate signed change rows after applying the view's projections and
  * filters. Identical projected rows cancel even across a parent overwrite.
  */
private[commands] object NetProjection {
  import DistinctPresence.{quote, SignColumn}

  def signed(
      spark: SparkSession,
      input: LogicalPlan,
      sources: Seq[String],
      read: String => DataFrame
  ): Option[DataFrame] = {
    val names = input.output.map(_.name.toLowerCase(java.util.Locale.ROOT))
    if (
      names.isEmpty || names.distinct != names || names.exists(_.startsWith("openivm_")) ||
      !input.output.forall(a => CdfNetChangeGrouping.lossless(a.dataType)) ||
      input.exists(_.isInstanceOf[Generate]) ||
      MvDeterminism.varyingExpressions(input).nonEmpty ||
      input.exists(_.expressions.exists(_.exists(FullSourceSnapshot.changesWithoutCommit)))
    ) return None

    def changes(source: String): DataFrame = {
      val rows = read(source)
      require(!rows.columns.exists(_.equalsIgnoreCase(SignColumn)))
      val kind = col("_change_type")
      rows.withColumn(
        SignColumn,
        when(kind.isin("insert", "update_postimage"), lit(1))
          .when(kind.isin("delete", "update_preimage"), lit(-1))
          .otherwise(raise_error(lit("Unexpected CDF row in signed projection")))
      )
    }
    AppendOnlyProjection.signedProjection(spark, input, sources, requireLosslessInput = false, Some(changes))
  }

  def consolidated(rows: DataFrame): DataFrame = {
    val keys   = rows.columns.filterNot(_ == SignColumn).toSeq.map(k => col(quote(k)))
    val weight = coalesce(sum(col(SignColumn)), raise_error(lit("Invalid net row count")))
    rows.groupBy(keys: _*).agg(weight.as(SignColumn)).filter(col(SignColumn) =!= 0)
  }

  def changes(
      spark: SparkSession,
      query: => LogicalPlan,
      source: String,
      path: String,
      read: => DataFrame
  ): Option[DataFrame] = try {
    val plan   = InlineCTE(alwaysInline = true)(query)
    val target = spark.read.format("delta").load(path)
    if (target.schema.fields.map(f => f.name -> f.dataType).toSeq != plan.output.map(a => a.name -> a.dataType))
      None
    else signed(spark, plan, Seq(source), _ => read).map(consolidated)
  } catch { case NonFatal(_) => None }

  // Spark's EXCEPT ALL generator. Avoid materializing an array of row indices.
  private def expand(rows: DataFrame): DataFrame = {
    val input     = rows.queryExecution.analyzed
    val fields    = input.output.dropRight(1)
    val generator = ReplicateRows(Cast(input.output.last, LongType) +: fields)
    val output    = Generate(generator, input.output.indices, outer = false, None, fields.map(_.newInstance()), input)
    StreamingDatasetAccess.ofRows(rows.sparkSession, output)
  }

  def write(rows: DataFrame, target: String, path: String, version: Long)(
      bounded: (DataFrame, Long) => Option[String]
  ): Unit = {
    val spark  = rows.sparkSession
    val net    = rows.persist()
    val weight = col(SignColumn)
    try {
      val stats = net.agg(min(weight), max(weight), count(lit(1))).head()
      if (stats.isNullAt(0)) return
      val positive = net.filter(weight > 0)
      val inserts  = if (stats.getDecimal(1).longValueExact() > 1) expand(positive) else positive.drop(SignColumn)
      if (stats.getDecimal(0).longValueExact() >= 0)
        inserts.write.format("delta").mode("append").save(path)
      else {
        val old = spark.read.format("delta").option("versionAsOf", version).load(path)
        bounded(net.drop(SignColumn), stats.getLong(2)) match {
          case Some(filter) =>
            // Read every old row in the selected buckets. Add the signed changes
            // and expand the new multiplicity of each *exact* projected row.
            val prior = old.where(filter).withColumn(SignColumn, lit(1L))
            val next  = consolidated(prior.unionByName(net))
            val checked = next.where(
              when(weight > 0 && weight <= Long.MaxValue, lit(true))
                .otherwise(raise_error(lit("Invalid signed projection multiplicity")))
            )
            expand(checked).write
              .format("delta")
              .mode("overwrite")
              .option("replaceWhere", filter)
              .option("userMetadata", DeltaCommitClassifier.WindowCdfCommit)
              .save(path)
          case None =>
            // Wide change sets stay relational.
            val neg  = net.filter(weight < 0).withColumn(SignColumn, -weight)
            val keys = neg.drop(SignColumn)
            val matches =
              old.columns.map(name => col("t." + quote(name)).eqNullSafe(col("d." + quote(name)))).reduce(_ && _)
            val survivors = old.as("t").join(keys.as("d"), matches, "left_semi").exceptAll(expand(neg))
            WindowActiveKeys.replaceKeys(target, keys, survivors.union(inserts))
        }
      }
    } finally net.unpersist()
  }
}
