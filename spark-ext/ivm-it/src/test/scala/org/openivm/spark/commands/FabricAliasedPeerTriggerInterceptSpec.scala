package org.openivm.spark.commands

import java.util.Locale

import org.apache.commons.codec.binary.Base32
import org.openivm.spark.common.{MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

/** Fabric run 8 (#321) in intercept mode. A view learns of its upstream's refresh only through what the upstream
  * stages for each consumer it finds: a cascade delta, or an overwrite trigger when it emits none. A lakehouse
  * reports the upstream under an internal database, so the consumer records it under a name the upstream's own row
  * does not spell. The upstream must still find the consumer, and a view over the consumer must stay exact too.
  */
class FabricAliasedPeerTriggerInterceptSpec
    extends IvmParitySpecBase("fabric-aliased-peer-trigger")
    with InterceptMode {

  private def meta(mv: String): MvMetadata =
    MvCatalog.lookupStored(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get

  /** Lakehouse schema `db` with `src`, `peer` over it, `child` over `peer` and `grand` over `child`, kept exact
    * through three changes.
    */
  private def staysExact(db: String, peer: String): Unit = {
    val internal = new Base32(true)
      .encodeAsString(s"default%contoso%lakehouse%$db".getBytes("UTF-8"))
      .toLowerCase(Locale.ROOT)
      .replace("=", "")
    FabricLakehouseCatalog.alias(spark, db, internal)
    sql(s"CREATE DATABASE $db")
    sql(s"CREATE TABLE $db.src (id INT, k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $db.src VALUES (1,'a',10),(2,'b',20),(3,'a',30),(4,'c',5)")
    val body = peer.replace("{src}", s"$db.src")
    sql(s"CREATE MATERIALIZED VIEW $db.peer AS $body")
    sql(s"CREATE MATERIALIZED VIEW $db.child AS SELECT k, s FROM $db.peer")
    sql(s"CREATE MATERIALIZED VIEW $db.grand AS SELECT k, s FROM $db.child WHERE s > 15")
    meta(s"$db.child").sourceTables shouldBe Seq(s"$internal.peer")
    meta(s"$db.peer").name.database shouldBe Some(db)
    Seq(
      s"INSERT INTO $db.src VALUES (5,'a',40),(6,'d',8)",
      s"DELETE FROM $db.src WHERE id = 3",
      s"UPDATE $db.src SET v = v + 10 WHERE k = 'c'"
    ).foreach { change =>
      withClue(s"after $change: ") {
        sql(change)
        Seq("peer", "child", "grand").foreach(mv => refreshMv(s"$db.$mv"))
        assertMvCorrect(s"$db.child", body)
        assertMvCorrect(s"$db.grand", s"SELECT k, s FROM ($body) WHERE s > 15")
      }
    }
  }

  it("stages an aggregate upstream's cascade delta for a consumer that records it under the internal database") {
    staysExact("fat_sum", "SELECT k, SUM(v) AS s FROM {src} GROUP BY k")
  }

  it("stages a full-refresh upstream's change for a consumer that records it under the internal database") {
    staysExact(
      "fat_full",
      "SELECT k, v AS s FROM {src} WHERE v > 6 INTERSECT ALL SELECT k, v AS s FROM {src}"
    )
    meta("fat_full.peer").refreshType shouldBe org.openivm.spark.common.RefreshTypeCode.FullRefresh
  }
}
