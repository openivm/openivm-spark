package org.openivm.spark.commands

import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

/** An intercept-mode child reads its parent's table directly when it is created, recomputed under FULL or joined to
  * another changed input. A write to the parent's table that the parent's state does not acknowledge must not reach
  * the child: its REFRESH and a new CREATE refuse until the parent's own refresh acknowledges, repairs or recomputes it.
  */
class InterceptUpstreamAcknowledgementSpec extends IvmParitySpecBase("intercept-upstream-ack") with InterceptMode {

  private def createParent(prefix: String): (String, String) = {
    val src    = s"${prefix}_src"
    val parent = s"${prefix}_p"
    sql(s"CREATE TABLE $src (id INT, g INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,1,10),(2,1,20),(3,2,30)")
    sql(s"CREATE MATERIALIZED VIEW $parent AS SELECT id, g, v FROM $src")
    src -> parent
  }

  // Another session updates one of the parent's rows directly, as no refresh of the parent would.
  private def updateOutOfBand(parent: String): Unit =
    spark.newSession().sql(s"UPDATE delta.`${mvDataLocation(parent)}` SET v = v + 100 WHERE id = 1").collect()

  private def refused(body: => Any): String = intercept[IllegalStateException](body).getMessage

  it("refuses a new view over a parent whose table another writer updated") {
    val (src, parent) = createParent("iua_new")
    val body          = s"SELECT g, SUM(v) AS t FROM $parent GROUP BY g"
    updateOutOfBand(parent)
    refused(sql(s"CREATE MATERIALIZED VIEW iua_new_c AS $body").collect()) should include("does not acknowledge")
    spark.catalog.tableExists("iua_new_c") shouldBe false
    refreshMv(parent)
    sql(s"CREATE MATERIALIZED VIEW iua_new_c AS $body")
    assertMvCorrect("iua_new_c", s"SELECT g, SUM(v) AS t FROM $src GROUP BY g")
  }

  it("refuses a FULL child's refresh over the updated parent and keeps its rows") {
    val (src, parent) = createParent("iua_full")
    sql(s"CREATE MATERIALIZED VIEW iua_full_c REFRESH POLICY FULL AS SELECT id, v FROM $parent")
    val version = mvDataVersion("iua_full_c")
    updateOutOfBand(parent)
    refused(refreshMv("iua_full_c")) should include("does not acknowledge")
    mvDataVersion("iua_full_c") shouldBe version
    assertMvCorrect("iua_full_c", s"SELECT id, v FROM $src")
    refreshMv(parent)
    refreshMv("iua_full_c")
    assertMvCorrect("iua_full_c", s"SELECT id, v FROM $src")
  }

  it("refuses a joined child's refresh when its other input changes after the parent was updated") {
    val (src, parent) = createParent("iua_join")
    sql("CREATE TABLE iua_join_dim (g INT, label STRING) USING DELTA")
    sql("INSERT INTO iua_join_dim VALUES (1,'a'),(2,'b')")
    sql(
      s"CREATE MATERIALIZED VIEW iua_join_c AS SELECT p.id, p.v, d.label FROM $parent p JOIN iua_join_dim d ON p.g = d.g"
    )
    val version  = mvDataVersion("iua_join_c")
    val expected = s"SELECT f.id, f.v, d.label FROM $src f JOIN iua_join_dim d ON f.g = d.g"
    updateOutOfBand(parent)
    sql("UPDATE iua_join_dim SET label = 'a2' WHERE g = 1")
    refused(refreshMv("iua_join_c")) should include("does not acknowledge")
    mvDataVersion("iua_join_c") shouldBe version
    refreshMv(parent)
    refreshMv("iua_join_c")
    assertMvCorrect("iua_join_c", expected)
  }

  it("lets a child read through a property change on its parent's table") {
    val (src, parent) = createParent("iua_prop")
    sql(s"CREATE MATERIALIZED VIEW iua_prop_c AS SELECT g, SUM(v) AS t FROM $parent GROUP BY g")
    sql(s"INSERT INTO $src VALUES (4,2,40)")
    refreshMv(parent)
    sql(
      s"ALTER TABLE delta.`${mvDataLocation(parent)}` SET TBLPROPERTIES ('delta.logRetentionDuration'='interval 60 days')"
    )
    refreshMv("iua_prop_c")
    assertMvCorrect("iua_prop_c", s"SELECT g, SUM(v) AS t FROM $src GROUP BY g")
  }
}
