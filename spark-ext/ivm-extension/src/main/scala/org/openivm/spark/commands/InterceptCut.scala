package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{SourceLedgerEntry, StagingCatalog}

/** The source versions an intercept-mode read can name. A source's ledger records the version up to which its staged
  * changes describe every change, and an intercepted write advances both under the source's mutation lock. A read of
  * the ledger's versions under those locks therefore matches the changes staged so far, neither more nor less (#358).
  */
private[commands] object InterceptCut {

  /** Whether `captured` read every source in `tracked` at the version its ledger records. Hold the sources' mutation
    * locks.
    */
  def covers(spark: SparkSession, captured: CdfCreateSnapshots.Captured, tracked: Seq[String]): Boolean = {
    val read = captured.sources.filter(_.tracked).map(source => source.name -> source).toMap
    tracked.distinct.forall { name =>
      read.get(name).exists { source =>
        StagingCatalog.ledger(spark, name).contains(SourceLedgerEntry(source.tableId, source.version))
      }
    }
  }
}
