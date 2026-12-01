package org.openivm.spark.analyzer

private[spark] object PolicyBaselineLocks {
  def withLocks[A](sources: Seq[String])(body: => A): A = {
    def acquire(keys: List[String]): A = keys match {
      case Nil          => body
      case head :: tail => StagedDmlNode.withBaseTableMutationLock(head)(acquire(tail))
    }
    acquire(sources.map(_.trim.toLowerCase(java.util.Locale.ROOT)).distinct.sorted.toList)
  }
}
