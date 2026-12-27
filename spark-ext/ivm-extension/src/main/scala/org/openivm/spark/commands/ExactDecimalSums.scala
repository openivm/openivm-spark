package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.aggregate.{Average, Sum}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.types.{DataType, DecimalType}
import org.openivm.spark.common.{DeltaSourcePolicy, MvCatalog, MvMetadata, RefreshTypeCode}

/** A build that rounded each DECIMAL SUM or AVG of scale above 6 to 6 places when a refresh maintained it (#345) left
  * views that store those rounded sums, and a later build adds exact changes to them (#370). Where no STRING input
  * feeds such a view, [[ExactTextCdf]] never proved its rows, so its first refresh in CDF mode proves them once against
  * its definition at the cut its last refresh recorded, and the view records [[Property]] when they hold or are
  * recomputed. CREATE records it for the views it creates.
  */
private[commands] object ExactDecimalSums {

  val Property = "_ivm_exact_decimal_sums"

  private def rounded(dataType: DataType): Boolean = dataType match {
    case decimal: DecimalType => decimal.scale > 6
    case _                    => false
  }

  private def sums(plan: LogicalPlan): Boolean =
    plan.exists(_.expressions.exists(_.exists {
      case sum: Sum         => rounded(sum.dataType)
      case average: Average => rounded(average.dataType)
      case _                => false
    }))

  /** The record CREATE makes for a view whose analyzed definition is `plan`. */
  def created(plan: LogicalPlan): Map[String, String] = if (sums(plan)) Map(Property -> "true") else Map.empty

  /** Whether `meta`, whose analyzed definition is `query`, stores DECIMAL sums no refresh has proven, in a shape whose
    * stored rows the proof compares with its definition's.
    */
  def unproven(meta: MvMetadata, query: => LogicalPlan): Boolean =
    !meta.properties.contains(Property) && !meta.properties.contains(DeltaSourcePolicy.Property) &&
      meta.sourceTables.size == 1 && !meta.queryHasJoin &&
      Seq(RefreshTypeCode.AggregateGroup, RefreshTypeCode.SimpleAggregate, RefreshTypeCode.GroupRecompute)
        .contains(meta.refreshType) &&
      sums(query) && !EvaluationClock.dependsOn(query) &&
      query.output.forall(a => CdfNetChangeGrouping.supports(a.dataType))

  /** `meta`, recording that the DECIMAL sums it stores are exact. */
  def proven(meta: MvMetadata): MvMetadata = meta.copy(properties = meta.properties + (Property -> "true"))

  /** Records in the registration of `name`, after a refresh that proved its DECIMAL sums exact published its other
    * state, that they are. A refresh that ends before then records nothing, and the next one proves them again.
    */
  def record(spark: SparkSession, name: TableIdentifier): Unit =
    MvCatalog.lookupForRelation(spark, name).filterNot(_.properties.contains(Property)).foreach { stored =>
      MvCatalog.upsert(spark, proven(stored))
    }
}
