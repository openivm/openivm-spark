package org.openivm.spark.common

import java.sql.Timestamp
import java.time.{Instant, LocalDateTime, ZoneId, ZoneOffset}
import java.time.zone.ZoneRules

sealed trait ChangeWatermark {

  def encode: String
}

object ChangeWatermark {

  sealed trait TransactionTime extends ChangeWatermark

  /** Exact staging stamp of an intercept cut. */
  final case class TxnTs(timestamp: Timestamp) extends TransactionTime {
    override def encode: String = s"t:${timestamp.getTime}"
  }

  /** `Timestamp.toString` cut written by earlier releases. It is a local time of the writing JVM's
    * unrecorded default zone, so it never stands for an instant on its own. Collection either proves
    * the instant from the staging records or refuses; re-encoding keeps the original text.
    *
    * @param local  the local date-time the text spells
    * @param encode the persisted text
    */
  final case class LegacyTxnTs(local: LocalDateTime, encode: String) extends TransactionTime {

    private val utcMillis: Option[Long] =
      if (local.getNano % 1000000 != 0) None
      else Some(local.toInstant(ZoneOffset.UTC).toEpochMilli)

    /** Earliest and latest instants any JVM default zone could have written as this text. */
    def window: (Long, Long) = {
      val base = local.toInstant(ZoneOffset.UTC).toEpochMilli
      (base - LegacyTxnTs.MaxOffsetMillis, base + LegacyTxnTs.MaxOffsetMillis)
    }

    /** Whether some region zone of the time-zone database renders the instant `millis` as this text. */
    def couldDenote(millis: Long): Boolean =
      utcMillis.exists { base =>
        val offset = base - millis
        math.abs(offset) <= LegacyTxnTs.MaxOffsetMillis && offset % 1000L == 0L && {
          val instant = Instant.ofEpochMilli(millis)
          LegacyTxnTs.zones.exists(_.getOffset(instant).getTotalSeconds * 1000L == offset)
        }
      }
  }

  object LegacyTxnTs {
    // java.util.TimeZone accepts custom offsets up to 23:59.
    private val MaxOffsetMillis = 24L * 60L * 60L * 1000L
    // The shapes java.sql.Timestamp.valueOf accepts, read without a zone.
    private val Shape = """\s*(\d{4})-(\d{1,2})-(\d{1,2}) (\d{1,2}):(\d{1,2}):(\d{1,2})(?:\.(\d{1,9}))?\s*""".r
    private lazy val zones: Vector[ZoneRules] =
      ZoneId.getAvailableZoneIds.toArray(Array.empty[String]).toVector.map(id => ZoneId.of(id).getRules)

    def parse(raw: String): Option[LegacyTxnTs] =
      raw match {
        case Shape(year, month, day, hour, minute, second, fraction) =>
          val nanos = Option(fraction).fold(0)(f => (f + "0" * (9 - f.length)).toInt)
          scala.util
            .Try(LocalDateTime.of(year.toInt, month.toInt, day.toInt, hour.toInt, minute.toInt, second.toInt, nanos))
            .toOption
            .map(LegacyTxnTs(_, raw))
        case _ => None
      }
  }

  final case class DeltaVersion(version: Long) extends ChangeWatermark {
    override def encode: String = s"v:$version"
  }

  def decodeTxnTs(raw: String): Option[TransactionTime] =
    if (raw.startsWith("t:"))
      scala.util.Try(raw.substring(2).toLong).toOption.map(millis => TxnTs(new Timestamp(millis)))
    else LegacyTxnTs.parse(raw)

  def decodeDeltaVersion(raw: String): Option[DeltaVersion] =
    raw match {
      case s if s.startsWith("v:") => scala.util.Try(s.substring(2).toLong).toOption.map(DeltaVersion.apply)
      case _                       => None
    }
}
