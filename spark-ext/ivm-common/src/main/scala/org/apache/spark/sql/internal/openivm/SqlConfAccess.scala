package org.apache.spark.sql.internal.openivm

import org.apache.spark.internal.config.ConfigEntry
import org.apache.spark.sql.internal.SQLConf

import scala.jdk.CollectionConverters._

/** Unlike getAllDefinedConfs, use typed defaults and include internal entries. */
object SqlConfAccess {
  def effective(conf: SQLConf, defaults: Option[String => Boolean] = None): Map[String, String] = {
    // Lazily registered internal flags must match their earlier absence at the declared default.
    def value[T](entry: ConfigEntry[T]): Option[String] = {
      if (defaults.exists(include => !include(entry.key))) None
      else {
        val current = conf.getConf(entry)
        if (defaults.isEmpty && !entry.isPublic && entry.defaultValue.contains(current)) None
        else Option(entry.stringConverter(current))
      }
    }
    val entries = SQLConf.getConfigEntries().asScala.iterator.filter(_.key.startsWith("spark.sql.")).toVector
    // Spark ignores a removed key and reads an alternative name through its entry. Any other key without an entry may
    // belong to one that Spark registers later, so it counts.
    val inert = defaults.toSeq.flatMap { include =>
      SQLConf.removedSQLConfigs.keys ++ entries.filter(entry => include(entry.key)).flatMap(_.alternatives)
    }
    entries.foldLeft(conf.getAllConfs -- inert) { (all, entry) =>
      value(entry).fold(all - entry.key)(v => all.updated(entry.key, v))
    }
  }
}
