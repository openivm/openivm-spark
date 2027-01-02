package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class WindowStoredPartitionCdfSpec extends IvmParitySpecBase("window-stored-partition") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey  -> "true",
    "spark.sql.shuffle.partitions" -> "2"
  )

  it("repairs both logical owners of a colliding text partition without duplicating or losing either winner") {
    val src  = "wsp_src"
    val mv   = "wsp_rank"
    val hash = "792a792a792a792a792a792a792a792a"
    sql(s"CREATE TABLE $src(k STRING,t INT,v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES('',1,3),('',1,5),(NULL,1,3),(NULL,1,4),('x',1,9),('x',1,9)")
    sql(
      s"""CREATE MATERIALIZED VIEW $mv TBLPROPERTIES
         |('${MaterializedViewLifecycle.QueryHashKey}'='$hash') PARTITIONED BY(k)
         |REFRESH POLICY INCREMENTAL STRICT AS SELECT k,t,v FROM
         |(SELECT *,row_number() OVER(PARTITION BY k ORDER BY t) AS rn FROM $src) r WHERE rn=1""".stripMargin
    )
    val expected =
      s"""SELECT nullif(k,'') AS k,t,v FROM
         |(SELECT *,row_number() OVER(PARTITION BY k ORDER BY t,struct(k,t,v)) AS rn FROM $src) r WHERE rn=1""".stripMargin
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.refreshType shouldBe
      RefreshTypeCode.WindowPartition
    assertMvCorrect(mv, expected)
    MvCommandHelper.withSessionConf(
      spark,
      Map("spark.sql.shuffle.partitions" -> "1", "spark.sql.adaptive.enabled" -> "true")
    ) {
      Seq(
        s"INSERT INTO $src VALUES('',1,1)",
        s"INSERT INTO $src VALUES(NULL,1,0)",
        s"UPDATE $src SET v=6 WHERE k='' AND v=1",
        s"DELETE FROM $src WHERE k IS NULL AND v=0",
        s"DELETE FROM $src WHERE k=''"
      ).foreach { change =>
        sql(change)
        ExactTextCdf.forgetProofsForTesting()
        val refreshed = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
        refreshed.getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(mv, expected)
      }
    }
  }
}
