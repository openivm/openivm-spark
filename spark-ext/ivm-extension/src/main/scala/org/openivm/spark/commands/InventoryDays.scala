package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.types.{DateType, DayTimeIntervalType, TimestampType}

import java.time.{Instant, LocalDate, ZoneId}
import java.util.concurrent.TimeUnit
import scala.util.Try

/** The days of a daily inventory that a change can reach. An event covers the days from its own to the day before the
  * next event of its partition, and ends a fixed time after itself at the latest. So a changed event leaves every day
  * before its own alone, and the days from a given one on depend only on events from shortly before it.
  */
private[commands] object InventoryDays extends PredicateHelper {

  /** `time` and `sourceTime` are the event's time over the window's input and over the driving table, `labels` the
    * output columns that name the day, each with its value over the generated `day`.
    */
  final case class Proof(
      day: Attribute,
      time: Expression,
      sourceTime: Expression,
      reachMicros: Long,
      labels: Seq[(String, Expression)],
      zone: ZoneId
  ) {
    def dayOf(at: Instant): Int = at.atZone(zone).toLocalDate.toEpochDay.toInt

    /** An event before this instant covers no day from `first` on. The spare day keeps the bound simple, not tight. */
    def earliestEvent(first: Int): Long =
      TimeUnit.SECONDS.toMicros(LocalDate.ofEpochDay(first.toLong - 1L).atStartOfDay(zone).toEpochSecond) - reachMicros

    /** A condition on the stored rows that holds for exactly those of the days from `first` to `last`. */
    def stored(first: Int, last: Int, partitions: Seq[String], qualifier: String = ""): String = {
      val (name, label) = labels.find(l => partitions.contains(l._1)).getOrElse(labels.head)
      val values = (first to math.max(first, last)).map { d =>
        val value = label.transformUp { case a: Attribute if a.semanticEquals(day) => Literal(d, DateType) }
        Literal.create(value.eval(), label.dataType).sql
      }
      s"$qualifier${DistinctPresence.quote(name)} IN (${values.mkString(", ")})"
    }
  }

  private val TimestampPlusInterval = Set("TimeAdd", "TimestampAddInterval")
  private val DayFormats            = Set("yyyyMMdd", "yyyy-MM-dd")

  private def plain(e: Expression): Expression = e.transformUp {
    case r: RuntimeReplaceable                     => r.replacement
    case c: Cast if c.child.dataType == c.dataType => c.child
  }

  private def value(e: Expression): Option[Any] = if (e.foldable) Option(e.eval()) else None

  def prove(path: Seq[LogicalPlan], index: Int, sessionZone: String): Option[Proof] = Try {
    // Dates then never decrease as time passes.
    val zone = ZoneId.of(sessionZone, ZoneId.SHORT_IDS)
    require(zone.getRules.isFixedOffset)
    val window    = path(index).asInstanceOf[Window]
    val Seq(grid) = path.indices.take(index).filter(path(_).isInstanceOf[Generate]): @unchecked
    val generate  = path(grid).asInstanceOf[Generate]
    val days      = InventoryCalendar.daily(generate)
    val day       = generate.generatorOutput.head
    def atWindow(e: Expression, from: LogicalPlan): Expression =
      plain(InventoryCalendar.trace(e, from, window))

    val order = window.orderSpec.head
    require(order.direction == Ascending && order.nullOrdering == NullsFirst)
    // The analyzer may sort by a helper column. Only the driving table shows that two expressions are the same time.
    def atSource(e: Expression): Expression = plain(InventorySnapshot.lineage(path.drop(index + 1), e).last)
    val sourceTime                          = atSource(order.child)
    require(sourceTime.dataType == TimestampType)
    def isTime(e: Expression): Boolean =
      e.references.subsetOf(window.child.outputSet) && atSource(e).semanticEquals(sourceTime)
    val next = window.windowExpressions match {
      case Seq(a @ Alias(WindowExpression(lead: Lead, _), _))
          if value(lead.offset).contains(1) && lead.default.foldable && lead.default.eval() == null &&
            !lead.ignoreNulls && isTime(lead.input) =>
        a.toAttribute
    }
    def dateOf(e: Expression)(of: Expression => Boolean): Boolean = e match {
      case c: Cast => c.dataType == DateType && of(c.child)
      case _       => false
    }
    val (start, stop) = (atWindow(days.start, generate.child), atWindow(days.stop, generate.child))
    require(dateOf(start)(isTime))
    def untilNext(e: Expression): Boolean = e match {
      case Coalesce(Seq(DateSub(date, one), limit)) =>
        dateOf(date)(_.semanticEquals(next)) && value(one).contains(1) && limit.foldable
      case _ => false
    }
    def reach(e: Expression): Option[Long] = e match {
      case c: Cast if c.dataType == DateType =>
        c.child match {
          case shift: BinaryExpression
              if TimestampPlusInterval(shift.getClass.getSimpleName) && isTime(shift.left) &&
                shift.right.dataType.isInstanceOf[DayTimeIntervalType] =>
            value(shift.right).collect { case micros: Long if micros >= 0L => micros }
          case _ => None
        }
      case _ => None
    }
    val Seq(micros) = (stop match {
      case Least(Seq(a, b)) if untilNext(a) => reach(b).toSeq
      case Least(Seq(a, b)) if untilNext(b) => reach(a).toSeq
      case _                                => Nil
    }): @unchecked

    // The next event may only decide which days an event covers. Any other use could change an earlier day.
    val nonEmpty = GreaterThanOrEqual(stop, start)
    val visible = path.zipWithIndex.take(index).reverse.foldLeft(AttributeSet(next)) { case (hidden, (node, i)) =>
      def uses(e: Expression) = e.references.intersect(hidden).nonEmpty
      node match {
        case p: Project => AttributeSet(p.projectList.filter(uses).map(_.toAttribute))
        case f: Filter =>
          require(splitConjunctivePredicates(f.condition).filter(uses).forall {
            case e: GreaterThanOrEqual if i > grid => atWindow(e, f.child).semanticEquals(nonEmpty)
            case _                                 => false
          })
          hidden
        case _: Generate => hidden
        case j: Join     => require(!j.condition.exists(uses)); hidden
      }
    }
    require(path.head.outputSet.intersect(visible).isEmpty)

    val labels = path.head.output.flatMap { out =>
      Try(plain(InventorySnapshot.lineage(path.take(grid + 1), out).last)).toOption.collect {
        case a: Attribute if a.semanticEquals(day) => out.name -> a
        case f @ DateFormatClass(Cast(a: Attribute, TimestampType, _, _), Literal(format, _), _)
            if a.semanticEquals(day) && DayFormats(String.valueOf(format)) =>
          out.name -> f
      }
    }
    require(labels.nonEmpty)
    Proof(day, order.child, sourceTime, micros, labels, zone)
  }.toOption
}