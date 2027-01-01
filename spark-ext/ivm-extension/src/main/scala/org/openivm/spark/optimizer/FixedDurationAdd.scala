package org.openivm.spark.optimizer

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.Project
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{IntegerType, LongType, TimestampType}

import scala.util.Try

/** TIMESTAMPADD with a bounded hour offset can use elapsed microseconds in
  * fixed zones. Retain Spark's original expression for the extreme timestamps
  * at which adding an Int number of hours might overflow.
  */
private[spark] object FixedDurationAdd {
  private val Hour  = 3600000000L
  private val First = Long.MinValue - Int.MinValue.toLong * Hour
  private val Last  = Long.MaxValue - Int.MaxValue.toLong * Hour

  def apply(frame: DataFrame): DataFrame = {
    val plan = frame.queryExecution.analyzed
    val updated = plan.transformUp { case p: Project =>
      p.transformExpressionsUp {
        case t: TimestampAdd if eligible(t) =>
          val micros  = UnixMicros(t.timestamp)
          val offset  = Multiply(Cast(t.quantity, LongType), Literal(Hour))
          val bounded = And(GreaterThanOrEqual(micros, Literal(First)), LessThanOrEqual(micros, Literal(Last)))
          If(bounded, MicrosToTimestamp(Add(micros, offset)), t)
      }
    }
    if (updated eq plan) frame
    else
      Try(StreamingDatasetAccess.ofRows(frame.sparkSession, updated)).toOption
        .filter(_.schema == frame.schema)
        .getOrElse(frame)
  }

  private def eligible(t: TimestampAdd): Boolean =
    t.unit.equalsIgnoreCase("HOUR") &&
      (t.timestamp.isInstanceOf[Attribute] || t.timestamp
        .isInstanceOf[Literal]) && t.timestamp.dataType == TimestampType &&
      t.dataType == TimestampType && t.timeZoneId.exists(id =>
        Try(java.time.ZoneId.of(id).getRules.isFixedOffset).getOrElse(false)
      ) &&
      (t.quantity match {
        case c: Cast if c.dataType == LongType => c.child.dataType == IntegerType
        case q                                 => q.dataType == IntegerType
      })
}
