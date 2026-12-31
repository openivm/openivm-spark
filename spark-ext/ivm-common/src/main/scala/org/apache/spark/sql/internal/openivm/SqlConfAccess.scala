package org.apache.spark.sql.internal.openivm

import org.apache.spark.internal.config.ConfigEntry
import org.apache.spark.sql.internal.SQLConf

import scala.jdk.CollectionConverters._

/** SQLConf.getAllDefinedConfs is for display: it omits internal entries and can return a default's
  * definition rather than its value. Read each entry through the same typed accessor Spark uses.
  */
object SqlConfAccess {
  def effective(conf: SQLConf): Map[String, String] = {
    // Internal flags can register lazily (Spark 4.1's collation switches). Encode their
    // declared default by absence, whether or not the caller explicitly set it.
    def value[T](entry: ConfigEntry[T]): Option[(String, String)] = {
      val current = conf.getConf(entry)
      if (!entry.isPublic && entry.defaultValue.contains(current)) None
      else Option(entry.stringConverter(current)).map(entry.key -> _)
    }

    val entries = SQLConf
      .getConfigEntries()
      .asScala
      .iterator
      .filter(_.key.startsWith("spark.sql."))
      .toVector
    val explicit = conf.getAllConfs -- entries.map(_.key)
    explicit ++ entries.iterator.flatMap(entry => value(entry))
  }
}
