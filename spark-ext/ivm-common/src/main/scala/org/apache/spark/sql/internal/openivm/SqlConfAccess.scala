package org.apache.spark.sql.internal.openivm

import org.apache.spark.internal.config.ConfigEntry
import org.apache.spark.sql.internal.SQLConf

import scala.jdk.CollectionConverters._

/** SQLConf.getAllDefinedConfs is for display: it omits internal entries and can return a default's
  * definition rather than its value. Read each entry through the same typed accessor Spark uses.
  */
object SqlConfAccess {
  def effective(conf: SQLConf): Map[String, String] = {
    def value[T](entry: ConfigEntry[T]): Option[(String, String)] =
      Option(entry.stringConverter(conf.getConf(entry))).map(entry.key -> _)

    SQLConf
      .getConfigEntries()
      .asScala
      .iterator
      .filter(_.key.startsWith("spark.sql."))
      .flatMap(entry => value(entry))
      .toMap
  }
}
