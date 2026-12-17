package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.files.TahoeBatchFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.openivm.spark.common.CdfChangePropagation.ResolvedSource
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class LockedDeltaScanSpec extends IvmParitySpecBase("locked-delta-scan") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.WindowSnapshotCacheEnabledKey -> "true")

  it("binds only the captured snapshot and preserves removals and partition filters") {
    sql("""CREATE TABLE scan_items(id INT, region STRING) USING DELTA PARTITIONED BY (region)
       TBLPROPERTIES ('delta.enableDeletionVectors'='false','delta.checkpointInterval'='4')""")
    sql("INSERT INTO scan_items VALUES (1,'a'),(2,'b'),(3,NULL),(3,NULL)")
    val first   = DeltaTableVersion.latestOption(spark, "scan_items").get
    val current = spark.table("scan_items")
    val log     = DeltaTableVersion.deltaLogFromPlan(current.queryExecution.analyzed).get
    def bind(rows: DataFrame, version: Long): DataFrame =
      LockedDeltaScan.bind(ResolvedSource(rows, log, version))
    val captured = bind(current, first)
    sql("CREATE TABLE unrelated (id INT) USING DELTA")
    sql("INSERT INTO unrelated VALUES (1)")
    val other = spark.table("unrelated")
    assert(bind(other, first) eq other)
    val multi = current.unionByName(current)
    assert(bind(multi, first) eq multi)
    // Without a checksum, Delta remains responsible for file discovery.
    val hasChecksum = log.update().checksumOpt.isDefined
    if (spark.version.startsWith("4.")) assert(hasChecksum)
    assert((captured ne current) == hasChecksum)
    sql("DELETE FROM scan_items WHERE region='a'")
    sql("INSERT INTO scan_items VALUES (4,'c')")
    val after = spark.table("scan_items")
    assert(bind(after, first) eq after)
    def ids(rows: DataFrame): Seq[Int] = rows.collect().toSeq.map(_.getInt(0)).sorted
    if (hasChecksum) ids(captured) shouldBe Seq(1, 2, 3, 3)
    val updated = bind(after, first + 2)
    assert((updated ne after) == hasChecksum)
    ids(updated) shouldBe Seq(2, 3, 3, 4)
    ids(updated.where("region IS NULL OR region='c'")) shouldBe Seq(3, 3, 4)
    val pinned = sql(s"SELECT * FROM scan_items VERSION AS OF $first")
    assert(bind(pinned, first) eq pinned)
    assert(LockedDeltaScan.pinned(after, first + 2) eq after)
    assert(LockedDeltaScan.pinned(pinned, first + 2) eq pinned)
    val versioned = LockedDeltaScan.pinned(pinned, first)
    ids(versioned) shouldBe Seq(1, 2, 3, 3)
    val now   = sql(s"SELECT * FROM scan_items VERSION AS OF ${first + 2}")
    val fixed = LockedDeltaScan.pinned(now, first + 2)
    assert((fixed ne now) == hasChecksum)

    // A clock advance still scans all the data in parallel. Only its
    // file descriptors must fit in the driver's log budget.
    val budget = new org.apache.spark.sql.internal.SQLConf
    val head   = log.update()
    budget.setConfString("spark.sql.files.maxPartitionBytes", "1")
    LockedDeltaScan.committedFiles(head, budget, whole = false) shouldBe None
    LockedDeltaScan.committedFiles(head, budget, whole = true).isDefined shouldBe hasChecksum
    budget.setConfString("spark.sql.files.openCostInBytes", "1")
    LockedDeltaScan.committedFiles(head, budget, whole = true) shouldBe None

    ids(fixed) shouldBe Seq(2, 3, 3, 4)
    sql("INSERT INTO scan_items VALUES (5,'a')")
    val later = spark.table("scan_items")
    assert(bind(later, first + 3) eq later)
    ids(fixed) shouldBe Seq(2, 3, 3, 4)
  }

  it("checks locked source identities even when a replacement has the same version") {
    val name = "default.locked_items"
    sql(s"CREATE TABLE $name (k INT) USING DELTA")
    val rows    = spark.table(name)
    val log     = DeltaTableVersion.deltaLogFromPlan(rows.queryExecution.analyzed).get
    val current = log.update()
    val locked  = Map(name -> ResolvedSource(rows, log, current.version))
    val tableId = current.metadata.id
    val path    = log.dataPath.toString
    def check(location: String, id: String): Unit = {
      val vector   = s"""[{"tracked":true,"source":"$name","path":"$location","tableId":"$id"}]"""
      val props    = Map(CdfCreateSnapshots.Property -> vector)
      val expected = if (location == path && id == tableId) Map.empty[String, Long] else Map(name -> current.version)
      CdfCreateSnapshots.replacedSources(spark, props, Seq(name), locked) shouldBe expected
      CdfCreateSnapshots.replacedSources(spark, props, Seq(name)) shouldBe expected
    }
    check(path, tableId)
    check(path, "former-id")
    check(path + "-relocated", tableId)
  }

  it("uses the current deletion vector when the CRC omits AddFiles") {
    val option = "spark.databricks.delta.allFilesInCrc.enabled"
    val saved  = spark.conf.getOption(option)
    try {
      spark.conf.set(option, "false")
      sql("""CREATE TABLE scan_vectors USING DELTA
            |TBLPROPERTIES ('delta.enableDeletionVectors'='true')
            |AS SELECT id FROM range(100)""".stripMargin)
      def capture(): DataFrame = {
        val df    = spark.table("scan_vectors")
        val log   = DeltaTableVersion.deltaLogFromPlan(df.queryExecution.analyzed).get
        val snap  = log.update()
        val bound = LockedDeltaScan.bind(ResolvedSource(df, log, snap.version))
        if (spark.version.startsWith("4.")) {
          assert(snap.checksumOpt.exists(_.allFiles.isEmpty))
          assert(bound ne df)
        }
        bound
      }
      sql("DELETE FROM scan_vectors WHERE id = 6")
      val first = capture()
      sql("DELETE FROM scan_vectors WHERE id IN (7,8)")
      val second             = capture()
      def ids(df: DataFrame) = df.where("id BETWEEN 5 AND 9").collect().map(_.getLong(0)).sorted.toSeq
      if (spark.version.startsWith("4.")) ids(first) shouldBe Seq(5L, 7L, 8L, 9L)
      ids(second) shouldBe Seq(5L, 9L)
    } finally saved.fold(spark.conf.unset(option))(v => spark.conf.set(option, v))
  }

  it("binds the file list of a windowed plan's direct relation reads") {
    sql("""CREATE TABLE scan_window(k INT, v INT) USING DELTA
       TBLPROPERTIES ('delta.enableDeletionVectors'='false','delta.checkpointInterval'='4')""")
    sql("INSERT INTO scan_window VALUES (1,10),(1,20),(2,30)")
    val source = "default.scan_window"
    val plan = spark
      .sql("SELECT k, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM scan_window")
      .queryExecution
      .analyzed
    val captured = CdfCreateSnapshots.capture(spark, Seq(source), Map(source -> spark.table(source).schema), Nil, plan)
    val log      = DeltaTableVersion.deltaLogFromPlan(spark.table(source).queryExecution.analyzed).get
    val hasFileList = log.update().checksumOpt.flatMap(_.allFiles).isDefined
    sql("INSERT INTO scan_window VALUES (3,40)")
    val rows = captured.initialRows(spark, plan, Map(source -> spark.table(source)))
    rows.count() shouldBe 3L
    val locked = rows.queryExecution.analyzed.collect { case scan: LogicalRelation =>
      scan.relation match {
        case files: HadoopFsRelation => files.location.isInstanceOf[TahoeBatchFileIndex]
        case _                       => false
      }
    }
    locked shouldBe Seq(hasFileList)
  }
}
