package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{MvCatalog, MvMetadata}
import org.openivm.spark.streaming.StreamingTableMetadata

/** An internal execution target has an OpenIVM state shard, but never a Spark catalog relation. */
private[commands] object HiddenMvTarget {
  val OwnerKey = "_ivm_hidden_owner_v1"
  val PairKey  = "_ivm_hidden_pair_v1"

  final case class Target(owner: TableIdentifier, name: TableIdentifier, pair: ReservedCreate.Pair) {
    def properties: Map[String, String] = Map(OwnerKey -> owner.unquotedString, PairKey -> pair.token)
  }

  private val scope = new ThreadLocal[Target]

  private def same(a: TableIdentifier, b: TableIdentifier): Boolean =
    a.table == b.table && a.database == b.database && a.catalog == b.catalog

  def active(name: TableIdentifier): Option[Target] = Option(scope.get()).filter { target =>
    same(target.name, name) || same(MvCommandHelper.dataTableId(target.name), name)
  }

  def path(name: TableIdentifier): Option[String] = active(name).map(_.pair.child.path)

  def identifier(name: TableIdentifier): TableIdentifier =
    path(name).fold(name)(location => TableIdentifier(location, Some("delta")))

  def sql(name: TableIdentifier): Option[String] =
    path(name).map(location => s"`delta`.`${location.replace("`", "``")}`")

  def requireAccess(spark: SparkSession, name: TableIdentifier): Unit =
    MvCatalog.lookupReadOnly(spark, name).filter(_.properties.contains(OwnerKey)).foreach { meta =>
      require(owns(spark, name, meta), "HIDDEN_MATERIALIZED_VIEW: operate on the owning materialized view")
    }

  def requireProperties(name: TableIdentifier, properties: Map[String, String]): Unit = {
    val hidden = properties.filter { case (key, _) =>
      key.equalsIgnoreCase(OwnerKey) || key.equalsIgnoreCase(PairKey)
    }
    require(
      hidden.isEmpty || active(name).exists(_.properties == hidden),
      "Reserved hidden materialized view properties"
    )
  }

  def owns(spark: SparkSession, name: TableIdentifier, meta: MvMetadata): Boolean =
    active(name).exists { target =>
      val child = target.pair.child
      target.properties.forall { case (key, value) => meta.properties.get(key).contains(value) } &&
      StreamingTableMetadata.normalizePath(spark, meta.location) == child.path &&
      meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(child.tableId) && {
        val snapshot = DeltaLog.forTable(spark, new Path(child.path)).update()
        snapshot.version >= 0L && snapshot.metadata.id == child.tableId &&
        snapshot.metadata.configuration.get(ReservedCreate.PairKey).contains(target.pair.token)
      }
    }

  def apply[A](spark: SparkSession, target: Target)(body: => A): A = {
    require(scope.get() == null, "HIDDEN_MATERIALIZED_VIEW_DEPTH: nested hidden targets are not supported")
    require(target.name.database.nonEmpty && target.name != target.owner, "Invalid hidden materialized view name")
    require(
      ReservedCreate.recoverPair(
        spark,
        target.pair.token,
        target.pair.binding,
        target.pair.parent.path,
        target.pair.child.path
      ) == target.pair,
      "Hidden materialized view reservation changed"
    )
    Seq(target.name, MvCommandHelper.dataTableId(target.name)).foreach { name =>
      require(
        !MvCatalog.relationExists(spark, MvCommandHelper.sqlIdent(name)),
        "Hidden materialized view name has a public registration"
      )
    }
    scope.set(target)
    try body
    finally scope.remove()
  }
}
