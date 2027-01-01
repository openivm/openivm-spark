package org.apache.spark.sql.internal.openivm

import org.apache.spark.internal.config.ConfigEntry
import org.apache.spark.sql.internal.SQLConf

import scala.jdk.CollectionConverters._

/** Unlike getAllDefinedConfs, use typed defaults and include internal entries. */
object SqlConfAccess {
  def effective(conf: SQLConf, defaults: Option[String => Boolean] = None): Map[String, String] = {
    val explicit = conf.getAllConfs
    // Lazily registered internal flags must match their earlier absence at the declared default.
    def value[T](entry: ConfigEntry[T]): Option[String] = {
      val current = conf.getConf(entry)
      if (
        defaults.fold(!entry.isPublic && entry.defaultValue.contains(current))(include =>
          !explicit.contains(entry.key) && !include(entry.key)
        )
      ) None
      else Option(entry.stringConverter(current))
    }
    val entries = SQLConf.getConfigEntries().asScala.iterator.filter(_.key.startsWith("spark.sql.")).toVector
    entries.foldLeft(explicit) { (all, entry) =>
      value(entry).fold(all - entry.key)(v => all.updated(entry.key, v))
    }
  }
}
