package org.openivm.spark.commands

import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CompactCdfWriteSpec extends IvmParitySpecBase("compact-cdf-write") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.shuffle.partitions"                      -> "8",
    "spark.databricks.delta.snapshotPartitions"         -> "8",
    FeatureGate.ProfileRefreshKey                       -> "true",
    "spark.openivm.refresh.windowSnapshotCache.enabled" -> "true"
  )
  it("coalesces a bounded UNION before exact duplicate elimination on key repairs only") {
    sql("CREATE TABLE dup_a(k INT, tag STRING) USING DELTA")
    sql("CREATE TABLE dup_b(k INT, tag STRING) USING DELTA")
    sql("INSERT INTO dup_a VALUES (1,'a'),(2,'b'),(NULL,'c'),(2,'b')")
    sql("INSERT INTO dup_b VALUES (1,'a'),(3,NULL),(NULL,'c')")
    val union = "(SELECT * FROM dup_a UNION ALL SELECT * FROM dup_b) u"
    val q     = s"SELECT k,tag FROM $union GROUP BY k,tag"
    var bytes = Option.empty[Long]
    def hinted(query: String) = {
      bytes = None
      CompactCdfWrite(sql(query), Some(n => bytes = Some(n)))(_ => ())
    }
    val actual = hinted(q)
    val measured = Seq("dup_a", "dup_b").forall(name =>
      DeltaTableVersion.deltaLogOption(spark, name).get.update().checksumOpt.isDefined
    )
    bytes.isDefined shouldBe measured
    val hasLocalGroup = actual.queryExecution.analyzed.exists {
      case a: org.apache.spark.sql.catalyst.plans.logical.Aggregate =>
        a.child.isInstanceOf[org.apache.spark.sql.catalyst.plans.logical.Repartition]
      case _ => false
    }
    hasLocalGroup shouldBe measured
    actual.collect().toSeq should contain theSameElementsAs sql(q).collect().toSeq
    Seq(
      s"SELECT k, sum(k) FROM $union GROUP BY k",
      s"SELECT CAST(k AS DOUBLE) v FROM $union GROUP BY CAST(k AS DOUBLE)",
      "SELECT k FROM dup_a GROUP BY k"
    ).foreach { negative =>
      hinted(negative)
      bytes shouldBe None
    }
    val option = "spark.sql.files.openCostInBytes"
    val saved  = spark.conf.get(option)
    try {
      spark.conf.set(option, "1")
      hinted(q)
      bytes shouldBe None
    } finally spark.conf.set(option, saved)
    spark.conf.get("spark.sql.shuffle.partitions") shouldBe "8"
  }

  it("budgets small grouped and ranked writes without changing shuffle or partition columns") {
    sql("CREATE TABLE recent(k INT, t INT, region STRING) USING DELTA")
    sql("CREATE TABLE terminal(k INT, t INT, region STRING) USING DELTA")
    sql("INSERT INTO recent VALUES (1,1,'west'), (1,2,'east'), (NULL,2,'west')")
    sql("INSERT INTO terminal VALUES (1,2,'west'),(2,1,'north'),(NULL,2,'east')")
    def ranked(table: String): String =
      s"(SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC) rn FROM $table) WHERE rn=1)"
    val pair = s"""SELECT COALESCE(a.k,b.k) k, COALESCE(a.region,b.region) region, a.t ta, b.t tb
      |FROM ${ranked("recent")} a FULL OUTER JOIN ${ranked("terminal")} b ON a.k=b.k""".stripMargin
    def planned(q: String): Option[Int] = {
      var writers = Option.empty[Int]
      CompactCdfWrite(sql(q))(n => writers = Some(n))
      writers
    }
    val grouped = "SELECT k, count(*) n FROM recent GROUP BY k"
    val checked = DeltaTableVersion.deltaLogOption(spark, "recent").get.update().checksumOpt
    if (spark.version.startsWith("4.")) checked.isDefined shouldBe true
    if (checked.isDefined) {
      planned(pair) shouldBe Some(1)
      planned(grouped) shouldBe Some(1)
    }
    planned("SELECT * FROM recent") shouldBe None
    planned(pair.replace("a.k=b.k", "a.t=b.t")) shouldBe None
    planned(pair.replace("a.k=b.k", "a.k=a.t AND b.k=b.t")) shouldBe None
    planned(grouped + " ORDER BY k") shouldBe None
    planned("SELECT id,count(*) n FROM range(2) GROUP BY id") shouldBe None
    val option = "spark.sql.files.openCostInBytes"
    val saved  = spark.conf.get(option)
    try {
      checked.foreach { crc =>
        spark.conf.set(option, (crc.tableSizeBytes - 1L).toString)
        planned(grouped) shouldBe Some(2)
      }
      spark.conf.set(option, "1")
      planned(grouped) shouldBe None
    } finally spark.conf.set(option, saved)
    val view = "compact_winners"
    sql(
      s"""CREATE MATERIALIZED VIEW $view USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')
         |PARTITIONED BY (region) REFRESH POLICY INCREMENTAL STRICT AS $pair""".stripMargin
    )
    assertMvCorrect(view, pair)
    sql("INSERT INTO terminal VALUES (2,3,'south'),(3,4,'north')")
    sql("DELETE FROM recent WHERE t=2")
    refreshMv(view)
    assertMvCorrect(view, pair)
    spark.conf.get("spark.sql.shuffle.partitions") shouldBe "8"
    spark.conf.get("spark.databricks.delta.snapshotPartitions") shouldBe "8"
    val log = DeltaTableVersion.deltaLogFromPlan(spark.table(view).queryExecution.analyzed)
    log.get.update().metadata.partitionColumns.toList shouldBe List("region")
    if (checked.isDefined) {
      val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(view))
      steps.exists(_.stepName == "create_compact_writers") shouldBe true
    }
  }
}
