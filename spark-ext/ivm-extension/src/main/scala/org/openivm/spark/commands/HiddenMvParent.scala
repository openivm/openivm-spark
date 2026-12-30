package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{CreateCatalogPublicationAdmission, LakehouseRoots, MvMetadata}
import org.openivm.spark.streaming.StreamingTableMetadata

private[commands] object HiddenMvParent {
  val PairKey      = "_ivm_hidden_core_pair_v1"
  val BindingKey   = "_ivm_hidden_core_binding_v1"
  val ChildKey     = "_ivm_hidden_core_name_v1"
  val ChildPathKey = "_ivm_hidden_core_path_v1"

  final class Create private[HiddenMvParent] (
      val target: HiddenMvTarget.Target,
      querySql: String,
      split: ClockFreeCore.Split,
      val consumed: String
  ) {
    def properties: Map[String, String] = Map(
      PairKey                    -> target.pair.token,
      BindingKey                 -> target.pair.binding,
      ChildKey                   -> target.name.unquotedString,
      ChildPathKey               -> target.pair.child.path,
      ReservedCreate.ConsumedKey -> consumed
    )

    def validate(spark: SparkSession, sql: String, path: String, backed: Boolean): Unit = {
      require(
        querySql == sql && !backed &&
          StreamingTableMetadata.normalizePath(spark, path) == target.pair.parent.path,
        "Hidden parent CREATE changed its definition or physical layout"
      )
      require(
        LakehouseRoots.managedTablesRoot(spark, target.owner.database).isEmpty,
        "Hidden parent CREATE requires pair-aware managed-table staging"
      )
    }

    def rows(spark: SparkSession, expected: DataFrame): DataFrame =
      HiddenMvTarget(spark, target) {
        val result                   = HiddenMvTarget.parentRows(spark, target.name, split, consumed)
        def layout(frame: DataFrame) = frame.schema.fields.toSeq.map(f => f.name -> f.dataType)
        require(layout(result) == layout(expected), "Hidden parent output differs from its CREATE layout")
        result
      }

    def verifyCommit(spark: SparkSession, path: String): Unit = {
      val snapshot = DeltaLog.forTable(spark, new Path(path)).update()
      require(
        snapshot.version >= 0L && snapshot.metadata.id == target.pair.parent.tableId &&
          snapshot.metadata.configuration.get(ReservedCreate.PairKey).contains(target.pair.token) &&
          snapshot.metadata.configuration.get(ReservedCreate.ConsumedKey).contains(consumed),
        "Hidden parent commit does not match its consumed child generation"
      )
    }

    def restoreRegistration(spark: SparkSession, meta: MvMetadata): Unit = {
      validate(spark, meta.querySql, meta.location, meta.usesBackingDataTable)
      require(
        properties.forall { case (key, value) => meta.properties.get(key).contains(value) } &&
          meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(target.pair.parent.tableId),
        "Hidden parent registration differs from its pair publication"
      )
      verifyCommit(spark, meta.location)
      CreateCatalogPublicationAdmission.withPermit(spark) {
        val present = MvCommandHelper.validateCatalogRegistration(
          spark,
          target.owner,
          meta.location,
          requireExists = false,
          Some(target.pair.parent.tableId)
        )
        if (!present)
          spark.sql(MvCommandHelper.createCatalogRegistrationSql(target.owner, meta.location))
        MvCommandHelper.validateCatalogRegistration(
          spark,
          target.owner,
          meta.location,
          requireExists = true,
          Some(target.pair.parent.tableId)
        )
      }
    }
  }

  private val creating = new ThreadLocal[Create]

  def active(name: TableIdentifier): Option[Create] =
    Option(creating.get()).filter(_.target.owner == name)

  def requireProperties(properties: Map[String, String]): Unit = {
    val reserved = Set(PairKey, BindingKey, ChildKey, ChildPathKey, ReservedCreate.ConsumedKey)
      .map(_.toLowerCase(java.util.Locale.ROOT))
    require(
      !properties.keys.exists(key => reserved(key.toLowerCase(java.util.Locale.ROOT))),
      "Reserved hidden parent properties"
    )
  }

  def publishCreate[A](
      spark: SparkSession,
      name: TableIdentifier,
      querySql: String,
      split: ClockFreeCore.Split,
      consumed: String
  )(body: => A): A = {
    require(creating.get() == null, "Nested hidden parent publication")
    val target = HiddenMvTarget.owner(name).getOrElse {
      throw new IllegalStateException("Hidden parent publication requires its owning input scope")
    }
    val receipt = ReservedCreate.recoverConsumption(spark, target.pair, consumed)
    require(target.inputOperation.contains(receipt.input), "Hidden parent consumption changed input operation")
    val input = ReservedCreate.recoverInput(spark, target.pair, receipt.input).get
    require(input.parentVersion == -1L, "Hidden parent CREATE requires an unpublished input operation")
    creating.set(new Create(target, querySql, split, consumed))
    try body
    finally creating.remove()
  }
}
