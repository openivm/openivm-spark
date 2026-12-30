package org.openivm.spark.commands

import java.util.concurrent.atomic.AtomicInteger

import org.apache.hadoop.fs.{LocalFileSystem, Path}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

object ManagedDropBackfillDisk {
  @volatile var owned = Option.empty[String]
  val delayed         = new AtomicInteger()
  val pending         = new AtomicInteger()
}

class ManagedDropBackfillDisk extends LocalFileSystem {
  override def delete(path: Path, recursive: Boolean): Boolean = {
    val removed = super.delete(path, recursive)
    if (removed && ManagedDropBackfillDisk.owned.contains(path.toUri.getPath)) {
      ManagedDropBackfillDisk.pending.set(2); ManagedDropBackfillDisk.delayed.incrementAndGet()
    }
    removed
  }

  override def exists(path: Path): Boolean =
    super.exists(path) || (ManagedDropBackfillDisk.owned.contains(path.toUri.getPath) &&
      ManagedDropBackfillDisk.pending.getAndUpdate(n => math.max(0, n - 1)) > 0)
}

abstract class ManagedDropBackfillScenarios extends IvmParitySpecBase("managed-drop-backfill") { self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.hadoop.fs.file.impl"               -> classOf[ManagedDropBackfillDisk].getName,
    "spark.hadoop.fs.file.impl.disable.cache" -> "true",
    "spark.openivm.managedTablesRoot"         -> s"$warehouseDir/Tables"
  )

  it("repeatedly recreates an owned MV immediately after DROP with delayed delete visibility") {
    val src  = s"mdb_src_$modeLabel"
    val view = s"mdb_view_$modeLabel"
    sql(s"CREATE TABLE $src (k INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1), (1)")
    val body = s"SELECT k FROM $src"
    val ddl  = s"CREATE MATERIALIZED VIEW $view AS $body"
    sql(ddl).collect()
    try {
      (2 to 3).foreach { round =>
        val location = org.openivm.spark.common.MvCatalog.lookupStored(spark, TableIdentifier(view)).get.location
        ManagedDropBackfillDisk.owned = Some(new Path(location).toUri.getPath)
        sql(s"INSERT INTO $src VALUES ($round)")
        val before = ManagedDropBackfillDisk.delayed.get()
        sql(s"DROP MATERIALIZED VIEW $view").collect()
        ManagedDropBackfillDisk.delayed.get() should be > before
        sql(ddl).collect()
        assertMvCorrect(view, body)
      }
    } finally ManagedDropBackfillDisk.owned = None
  }
}

class ManagedDropBackfillSpec    extends ManagedDropBackfillScenarios with InterceptMode
class ManagedDropBackfillCdfSpec extends ManagedDropBackfillScenarios with CdfMode
