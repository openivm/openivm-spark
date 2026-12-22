package org.openivm.spark.common

import java.sql.Timestamp

sealed trait ChangeWatermark {

  def encode: String
}

object ChangeWatermark {

  sealed trait TransactionTime extends ChangeWatermark {
    def timestamp: Timestamp
  }

  final case class TxnTs(timestamp: Timestamp) extends TransactionTime {
    override def encode: String = s"t:${timestamp.getTime}"
  }

  // A wall clock can still be read by its original driver, but re-encoding must not certify a guessed instant.
  private final case class LegacyTxnTs(timestamp: Timestamp, encode: String) extends TransactionTime

  final case class DeltaVersion(version: Long) extends ChangeWatermark {
    override def encode: String = s"v:$version"
  }

  def decodeTxnTs(raw: String): Option[TransactionTime] =
    if (raw.startsWith("t:"))
      scala.util.Try(raw.substring(2).toLong).toOption.map(millis => TxnTs(new Timestamp(millis)))
    else scala.util.Try(Timestamp.valueOf(raw)).toOption.map(ts => LegacyTxnTs(ts, raw))

  def decodeDeltaVersion(raw: String): Option[DeltaVersion] =
    raw match {
      case s if s.startsWith("v:") => scala.util.Try(s.substring(2).toLong).toOption.map(DeltaVersion.apply)
      case _                       => None
    }
}
