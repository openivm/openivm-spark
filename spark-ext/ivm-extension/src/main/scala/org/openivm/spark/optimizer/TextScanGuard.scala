package org.openivm.spark.optimizer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{
  Attribute,
  BinaryComparison,
  Cast,
  EqualTo,
  Expression,
  GetStructField,
  In,
  InSet,
  Literal,
  StartsWith,
  Substring
}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.delta.files.TahoeLogFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BinaryType, StringType}
import org.apache.spark.unsafe.types.UTF8String
import org.openivm.spark.common.FeatureGate

import scala.util.control.NonFatal

/** Keeps text that OpenIVM's own plans compare with a column exact when Spark or Delta narrows a scan (#562).
  *
  * Spark pushes a literal into Parquet through a Java string, which replaces bytes that aren't valid UTF-8 with
  * U+FFFD, and Delta's file statistics record such bytes the same way, so data skipping can drop a file holding rows
  * that a valid non-ASCII value matches ([[TextStatistics]]). This rule compares such a column with such a value as
  * bytes instead: the same result, which neither Parquet nor Delta pushes into the scan. It rewrites a comparison,
  * `IN` list or prefix test only when its text isn't valid UTF-8, or when the text is non-ASCII and the scanned Delta
  * version's statistics for the column could misplace it. ASCII text and clean statistics keep their pruning.
  *
  * It rewrites only plans that run on the session clones OpenIVM uses for its own refreshes, maintenance and compiled
  * programs ([[FeatureGate.TextScanGuardScopeKey]]), never a query of a user or of dbt.
  */
final class TextScanGuard(session: SparkSession) extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan =
    if (!TextScanGuard.active(session)) plan
    else
      plan.transformUpWithSubqueries {
        case filter: Filter if filter.resolved =>
          val exact = TextScanGuard.exact(session, filter.condition, filter.child)
          if (exact.fastEquals(filter.condition)) filter else filter.copy(condition = exact)
      }
}

object TextScanGuard {

  def active(session: SparkSession): Boolean =
    SQLConf.get.getConfString(FeatureGate.TextScanGuardScopeKey, "false").trim.equalsIgnoreCase("true") &&
      FeatureGate.enabled(session) && FeatureGate.textScanGuardEnabled(session)

  /** A column, or a nested field of one, named by its path from the column. */
  private final case class TextColumn(attribute: Attribute, path: Seq[String])

  private def column(e: Expression): Option[TextColumn] = e match {
    case a: Attribute      => Some(TextColumn(a, Seq(a.name)))
    case g: GetStructField => column(g.child).map(c => c.copy(path = c.path :+ g.extractFieldName))
    case _                 => None
  }

  private object Text {
    def unapply(e: Expression): Option[TextColumn] = if (e.dataType == StringType) column(e) else None
  }

  private def value(literal: Expression): Option[Array[Byte]] = literal match {
    case Literal(text: UTF8String, _) => Some(text.getBytes)
    case _                            => None
  }

  private def bytes(e: Expression): Expression = Cast(e, BinaryType)

  private def binary(literal: Expression): Expression = Literal(value(literal).orNull, BinaryType)

  private def snapshot(scan: LogicalRelation): Option[Snapshot] = scan.relation match {
    case relation: HadoopFsRelation =>
      relation.location match {
        case index: TahoeLogFileIndex => Some(index.getSnapshot)
        case _                        => None
      }
    case _ => None
  }

  /** `condition` with every comparison of `child`'s text that a scan could narrow inexactly evaluated on bytes. */
  private[optimizer] def exact(session: SparkSession, condition: Expression, child: LogicalPlan): Expression = {
    lazy val scans = child.collectLeaves().collect { case scan: LogicalRelation => scan }
    val known      = scala.collection.mutable.Map.empty[TextColumn, Option[TextStatistics.Suspicion]]

    // Only a Delta scan that skips files by statistics can misplace valid text; Parquet compares its bytes.
    def suspicion(c: TextColumn): Option[TextStatistics.Suspicion] =
      known.getOrElseUpdate(
        c,
        scans.find(_.output.exists(_.exprId == c.attribute.exprId)).flatMap { scan =>
          try
            snapshot(scan).flatMap(version =>
              TextStatistics.physicalPath(version, c.path).map(TextStatistics.of(session, version, _))
            )
          catch { case NonFatal(_) => Some(TextStatistics.Unknown) }
        }
      )

    def risky(c: TextColumn, literal: Expression): Boolean = value(literal).exists { text =>
      !TextStatistics.ascii(text) && (!TextStatistics.validUtf8(text) || suspicion(c).exists(_.misplaces(text)))
    }

    def literals(list: Seq[Expression]): Boolean = list.nonEmpty && list.forall(_.isInstanceOf[Literal])

    condition.transformUp {
      case compare: BinaryComparison =>
        (compare.left, compare.right) match {
          case (Text(c), literal: Literal) if risky(c, literal) =>
            compare.withNewChildren(Seq(bytes(compare.left), binary(literal)))
          case (literal: Literal, Text(c)) if risky(c, literal) =>
            compare.withNewChildren(Seq(binary(literal), bytes(compare.right)))
          case _ => compare
        }
      case in @ In(Text(c), list) if literals(list) && list.exists(risky(c, _)) =>
        In(bytes(in.value), list.map(binary))
      case in @ InSet(Text(c), set) if set.exists(v => risky(c, Literal(v, StringType))) =>
        In(bytes(in.child), set.toSeq.map(v => binary(Literal(v, StringType))))
      case starts @ StartsWith(Text(c), prefix: Literal) if risky(c, prefix) =>
        val length = value(prefix).map(_.length).getOrElse(0)
        EqualTo(Substring(bytes(starts.left), Literal(1), Literal(length)), binary(prefix))
    }
  }
}
