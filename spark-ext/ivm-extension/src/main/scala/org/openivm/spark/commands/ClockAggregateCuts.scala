package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, LogicalPlan}
import org.apache.spark.sql.functions.col
import org.openivm.spark.common.{ChangeWatermark, DeltaTableVersion}

/** A signed refresh first takes the source images at the old clock and then slides the new input. With a single changed join side,
  * its images join against the other side at its unchanged version. Two changed inputs cannot use this expansion.
  */
private[commands] object ClockAggregateCuts {
  final case class Read(cut: CdfCreateSnapshots.Captured, condition: Expression) {
    def rows(spark: SparkSession, a: Aggregate, source: LogicalPlan): DataFrame =
      cut.initialRows(spark, a.copy(child = Filter(condition, source)))
  }
  final case class Parts(removed: Option[Read], added: Option[Read], leaving: Option[Read], entering: Option[Read])

  def eligible(shape: SlidingClockAggregate.Shape, input: ClockedCdf.Inputs, allowJoinedImages: Boolean): Boolean = {
    val spark = input.spark
    val batch = input.batches.headOption
    val supported = batch.forall(b =>
      b.hasBaseline && b.endVersionInclusive > b.startVersionExclusive &&
        shape.sourceNames.contains(
          b.baseTable
        ) && (shape.sourceNames.size == 1 || allowJoinedImages) && input.batches.size == 1
    )
    supported && input.rowsProven && input.regional && input.originalTables.isEmpty && !input.reconcileOwners &&
    input.agedPrior.isEmpty && input.policies.values.forall(!_.skip) &&
    input.pinned.sources.map(_.name).toSet == shape.sourceNames && input.pinned.sources.forall { s =>
      val change = batch.filter(_.baseTable == s.name)
      s.tracked && change.forall(_.endVersionInclusive == s.version) && input.meta.changeWatermarks
        .get(s.name)
        .contains(ChangeWatermark.DeltaVersion(change.fold(s.version)(_.startVersionExclusive)))
    } && DeltaTableVersion.requireLatest(spark, input.meta.location) == input.meta.lastVersion
  }

  def parts(shape: SlidingClockAggregate.Shape, input: ClockedCdf.Inputs, from: Long, to: Long): Option[Parts] = {
    val spark = input.spark
    val zone  = spark.sessionState.conf.sessionLocalTimeZone
    val edges = shape.bounds.map { b =>
      def bound(at: Long): Literal = Literal(ClockDelta.valueAt(spark, b.right, zone, at).get, b.right.dataType)
      val old                      = bound(from)
      val now                      = bound(to)
      val cmp =
        java.lang.Long.compare(now.value.asInstanceOf[Number].longValue, old.value.asInstanceOf[Number].longValue)
      val floor = b.isInstanceOf[GreaterThan] || b.isInstanceOf[GreaterThanOrEqual]
      (b.withNewChildren(Seq(b.left, old)), b.withNewChildren(Seq(b.left, now)), if (floor) cmp else -cmp)
    }
    if (ClockDepartureCost.preferCurrent(input, shape.source, edges)) return None
    def band(entering: Boolean): Option[Expression] = {
      val other = edges.collect {
        case (old, _, direction) if entering && direction < 0  => Not(old): Expression
        case (_, now, direction) if !entering && direction > 0 => Not(now): Expression
      }
      other.reduceOption(Or).map { outside =>
        val inside = edges.map(e => if (entering) e._2 else e._1).reduce(And)
        And(inside, outside)
      }
    }
    val images = input.batches.headOption.flatMap { b =>
      ClockDelta.changeRows(input, b).fold(reason => throw new IllegalStateException(reason), identity).map { changes =>
        val old = edges.map(_._1).reduce(And)
        def image(first: String, second: String) =
          Read(input.pinned.withInput(b.baseTable, () => changes.where(col("_change_type").isin(first, second))), old)
        image("delete", "update_preimage") -> image("insert", "update_postimage")
      }
    }
    Some(
      Parts(
        images.map(_._1),
        images.map(_._2),
        band(false).map(Read(input.pinned, _)),
        band(true).map(Read(input.pinned, _))
      )
    )
  }
}
