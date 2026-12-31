package org.openivm.spark.commands

import java.io.File
import java.util.UUID

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ReservedCreatePairSpec extends IvmParitySpecBase("reserved-create-pair") with CdfMode {
  private def path(label: String): String = new File(warehouseDir, label).toURI.toString

  private def write(member: ReservedCreate.Member, pair: Option[ReservedCreate.Pair]): Unit = {
    ReservedCreate.write(
      spark,
      member.path,
      spark.sql("SELECT CAST(1 AS INT) AS id UNION ALL SELECT CAST(1 AS INT)"),
      Map(CreateCommitReceipt.TokenKey -> member.writeToken),
      Nil,
      Nil,
      Set.empty,
      "pair-definition",
      "",
      pair
    )
    ()
  }

  it("recovers both reserved identities after the child write and commits only the reserved parent") {
    val pair = ReservedCreate.reservePair(spark, "pair-definition", path("parent"), path("child"))
    write(pair.child, Some(pair))
    val session = spark.newSession()
    val recovered = ReservedCreate.recoverPair(
      session,
      pair.token,
      pair.binding,
      pair.parent.path,
      pair.child.path
    )
    assert(recovered == pair)
    write(recovered.parent, Some(recovered))
    Seq(pair.parent, pair.child).foreach { member =>
      val target = DeltaLog.forTable(spark, new Path(member.path)).update()
      assert(target.metadata.id == member.tableId)
      assert(target.metadata.configuration(ReservedCreate.PairKey) == pair.token)
      val expected = spark.sql("SELECT CAST(1 AS INT) AS id UNION ALL SELECT CAST(1 AS INT)")
      val rows     = spark.read.format("delta").load(member.path)
      assert(rows.exceptAll(expected).count() == 0L)
      assert(expected.exceptAll(rows).count() == 0L)
    }
    intercept[IllegalArgumentException](write(pair.child, Some(pair)))
  }

  it("refuses changed pair bindings, exchanged members and forged identities before writing") {
    val pair = ReservedCreate.reservePair(spark, "pair-definition", path("fenced-parent"), path("fenced-child"))
    intercept[IllegalArgumentException] {
      ReservedCreate.recoverPair(spark, pair.token, "changed", pair.parent.path, pair.child.path)
    }
    intercept[IllegalArgumentException] {
      ReservedCreate.recoverPair(spark, pair.token, pair.binding, pair.child.path, pair.parent.path)
    }
    intercept[IllegalArgumentException] {
      write(pair.parent, Some(pair.copy(parent = pair.parent.copy(tableId = UUID.randomUUID().toString))))
    }
    intercept[IllegalArgumentException] {
      write(pair.parent.copy(writeToken = UUID.randomUUID().toString), Some(pair))
    }
    intercept[IllegalArgumentException] {
      write(pair.parent.copy(path = path("foreign")), Some(pair))
    }
    assert(DeltaLog.forTable(spark, new Path(pair.parent.path)).update().version == -1L)
    assert(DeltaLog.forTable(spark, new Path(pair.child.path)).update().version == -1L)
  }

  it("refuses overlapping pair paths and already occupied members") {
    intercept[IllegalArgumentException] {
      ReservedCreate.reservePair(spark, "x" * 65536, path("large-parent"), path("large-child"))
    }
    intercept[IllegalArgumentException] {
      ReservedCreate.reservePair(spark, "pair-definition", path("same"), path("same"))
    }
    intercept[IllegalArgumentException] {
      ReservedCreate.reservePair(spark, "pair-definition", path("outer"), path("outer/child"))
    }
    val occupied = ReservedCreate.Member(path("occupied"), "", UUID.randomUUID().toString)
    write(occupied, None)
    intercept[IllegalArgumentException] {
      ReservedCreate.reservePair(spark, "pair-definition", path("empty"), occupied.path)
    }
    val target = DeltaLog.forTable(spark, new Path(occupied.path)).update()
    assert(!target.metadata.configuration.contains(ReservedCreate.PairKey))
  }

  it("discovers an unpublished pair without a client token and allocates fresh identities after removal") {
    val parent = path("discoverable-parent")
    val child  = path("discoverable-child")
    val pair   = ReservedCreate.reserveDiscoverablePair(spark, "pair-definition", parent, child)
    val retry  = ReservedCreate.reserveDiscoverablePair(spark.newSession(), "pair-definition", parent, child)
    assert(retry == pair)
    assert(ReservedCreate.loadUnmanagedDiscovery(spark.newSession(), parent).contains(pair))
    intercept[IllegalArgumentException] {
      ReservedCreate.reserveDiscoverablePair(spark, "changed-definition", parent, child)
    }
    intercept[IllegalArgumentException] {
      ReservedCreate.reserveDiscoverablePair(spark, "pair-definition", parent, path("another-child"))
    }
    intercept[IllegalArgumentException](write(pair.parent, None))
    assert(DeltaLog.forTable(spark, new Path(parent)).update().version == -1L)
    write(pair.child, Some(pair))
    write(pair.parent, Some(pair))
    val rows     = spark.read.format("delta").load(parent)
    val expected = spark.sql("SELECT CAST(1 AS INT) AS id UNION ALL SELECT CAST(1 AS INT)")
    assert(rows.exceptAll(expected).count() == 0L)
    assert(expected.exceptAll(rows).count() == 0L)
    val target = new Path(parent)
    assert(target.getFileSystem(spark.sessionState.newHadoopConf()).delete(target, true))
    DeltaLog.invalidateCache(spark, target)
    intercept[IllegalArgumentException] {
      ReservedCreate.reserveDiscoverablePair(spark, "pair-definition", parent, child)
    }
    val childTarget = new Path(child)
    assert(childTarget.getFileSystem(spark.sessionState.newHadoopConf()).delete(childTarget, true))
    DeltaLog.invalidateCache(spark, childTarget)
    val recreated = ReservedCreate.reserveDiscoverablePair(spark, "pair-definition", parent, child)
    assert(recreated.parent.tableId != pair.parent.tableId)
    assert(recreated.child.tableId != pair.child.tableId)
    assert(recreated.parent.writeToken != pair.parent.writeToken)
    assert(recreated.child.writeToken != pair.child.writeToken)
    assert(ReservedCreate.recoverPair(spark, pair.token, pair.binding, parent, child) == pair)
  }
}
