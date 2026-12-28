package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.AddFile
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

abstract class CascadedUnreadChangesSpec(slug: String) extends IvmParitySpecBase(slug) {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey -> "true"
  )

  it("does not rewrite readers of unchanged columns, but preserves mixed signed multiplicities") {
    val prefix    = s"cuc_${slug.replace('-', '_')}"
    val source    = s"${prefix}_source"
    val parent    = s"${prefix}_parent"
    val grouped   = s"${prefix}_group"
    val projected = s"${prefix}_project"
    sql(s"CREATE TABLE $source(id BIGINT, a STRING, b BIGINT, stamp INT) USING DELTA")
    sql(s"INSERT INTO $source SELECT id, IF(id % 3 = 0, NULL, CAST(id % 5 AS STRING)), id, 1 FROM range(100)")
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE MATERIALIZED VIEW $parent $policy AS SELECT * FROM $source")
    val group   = s"SELECT a, COUNT(*) AS n, SUM(b) AS s FROM $parent GROUP BY a"
    val project = s"SELECT id, a FROM $parent WHERE b % 2 = 0"
    sql(s"CREATE MATERIALIZED VIEW $grouped $policy AS $group")
    sql(s"CREATE MATERIALIZED VIEW $projected $policy AS $project")
    def log(view: String): DeltaLog = {
      val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
      DeltaLog.forTable(spark, new Path(meta.location))
    }
    val logs   = Seq(grouped, projected).map(view => view -> log(view)).toMap
    val before = logs.map { case (view, delta) => view -> delta.update().version }
    sql(s"UPDATE $source SET stamp = 2")
    refreshMv(parent)
    refreshMv(grouped)
    refreshMv(projected)
    assertMvCorrect(parent, s"SELECT * FROM $source")
    assertMvCorrect(grouped, group)
    assertMvCorrect(projected, project)
    logs.foreach { case (view, delta) =>
      val writes = delta
        .getChanges(before(view) + 1L)
        .flatMap(_._2)
        .collect {
          case file: AddFile if file.dataChange => file
        }
        .toSeq
      withClue(s"$view rewrote ${writes.size} files after an unread-column update: ") {
        writes shouldBe empty
      }
    }
    sql(s"UPDATE $source SET stamp = 3")
    sql(s"UPDATE $source SET a = 'changed', b = b + 1 WHERE id = 4")
    sql(s"DELETE FROM $source WHERE id = 3")
    sql(s"INSERT INTO $source VALUES (101, NULL, 12, 3), (102, NULL, 12, 3)")
    refreshMv(parent)
    refreshMv(grouped)
    refreshMv(projected)
    assertMvCorrect(grouped, group)
    assertMvCorrect(projected, project)
  }
}

class CascadedUnreadChangesCdfSpec extends CascadedUnreadChangesSpec("cascade-unread-cdf") with CdfMode

class CascadedUnreadChangesInterceptSpec
    extends CascadedUnreadChangesSpec("cascade-unread-intercept")
    with InterceptMode

class CascadedUnreadTerminalCdfSpec extends CascadedUnreadChangesSpec("cascade-unread-terminal") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf + ("spark.sql.shuffle.partitions" -> "500")
}
