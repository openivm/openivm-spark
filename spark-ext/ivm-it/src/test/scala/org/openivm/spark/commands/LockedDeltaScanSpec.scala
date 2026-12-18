package org.openivm.spark.commands

import org.apache.hadoop.fs.{FSDataInputStream, LocalFileSystem, Path}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.files.TahoeBatchFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.openivm.spark.common.CdfChangePropagation.ResolvedSource
import org.openivm.spark.common.rocksdb.OpenIvmRocksDBRegistry
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.jdk.CollectionConverters._

private[commands] object SliceReadFs {
  private val sources           = Set("scan_history", "scan_probe", "scan_sparse", "scan_hints", "scan_labels")
  private val opened            = new java.util.concurrent.ConcurrentLinkedQueue[String]()
  def files(read: => Unit): Int = counts(read).size
  def counts(read: => Unit): Map[String, Int] = {
    opened.clear()
    read
    opened.asScala.toVector.groupBy(identity).map { case (name, accesses) => name -> accesses.size }
  }
}

private[commands] final class SliceReadFs extends LocalFileSystem {
  override def open(path: Path, bufferSize: Int): FSDataInputStream = {
    val stream = super.open(path, bufferSize)
    if (path.getName.endsWith(".parquet") && SliceReadFs.sources(path.getParent.getName))
      SliceReadFs.opened.add(path.getName)
    stream
  }
}

class LockedDeltaScanSpec extends IvmParitySpecBase("locked-delta-scan") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.WindowSnapshotCacheEnabledKey                   -> "true",
    "spark.databricks.delta.stats.collect"                      -> "true",
    "spark.databricks.delta.dataSkipping.numIndexedCols"        -> "32",
    "spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true",
    FeatureGate.ProfileRefreshKey                               -> "true",
    "spark.hadoop.fs.file.impl"                                 -> classOf[SliceReadFs].getName,
    "spark.hadoop.fs.file.impl.disable.cache"                   -> "true"
  )

  private def assertSigned(view: String, before: Long, query: String): Unit = {
    val expected = sql(query)
    val columns  = expected.columns.toSeq
    val feed = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", before + 1)
      .load(mvDataLocation(view))
    def changes(kind: String, image: String) =
      feed.where(s"_change_type IN ('$kind', '$image')").select(columns.head, columns.tail: _*)
    val previous = spark.read
      .format("delta")
      .option("versionAsOf", before)
      .load(mvDataLocation(view))
      .select(columns.head, columns.tail: _*)
    val added   = previous.unionByName(changes("insert", "update_postimage"))
    val removed = expected.unionByName(changes("delete", "update_preimage"))
    added.exceptAll(removed).count() shouldBe 0L
    removed.exceptAll(added).count() shouldBe 0L
  }

  it("opens only the affected histories, keeping disjoint keys, NULLs and signed downstream changes") {
    sql("""CREATE TABLE scan_history(k STRING, spread INT, unindexed INT, seq BIGINT) USING DELTA
          |TBLPROPERTIES ('delta.dataSkippingNumIndexedCols'='2','delta.enableDeletionVectors'='true')""".stripMargin)
    spark
      .range(0L, 2048L, 1L, 8)
      .selectExpr("CAST(id DIV 256 AS STRING)", "CAST(id % 8 AS INT)", "CAST(id DIV 256 AS INT)", "id")
      .write
      .mode("append")
      .insertInto("scan_history")
    val version = DeltaTableVersion.latestOption(spark, "scan_history").get
    val raw     = sql(s"SELECT * FROM scan_history VERSION AS OF $version")
    val pinned  = LockedDeltaScan.pinned(raw, version, selective = true)
    if (spark.version.startsWith("4.")) assert(pinned ne raw)
    def opens(test: String): Int = SliceReadFs.files { pinned.where(test).collect() }
    opens("k = '1' OR k = '6'") shouldBe 2
    opens("k IN ('0','1','2','3','4','5','6','7')") shouldBe 8
    opens("spread = 1") shouldBe 8
    opens("unindexed = 1") shouldBe 8

    val query = """SELECT k AS owner, seq, ROW_NUMBER() OVER (PARTITION BY k ORDER BY seq) AS pos
                  |FROM scan_history""".stripMargin
    val policy     = "REFRESH POLICY INCREMENTAL STRICT"
    val view       = "scan_positions"
    val downstream = s"SELECT owner, COUNT(*) AS n, MAX(pos) AS hi FROM $view GROUP BY owner"
    sql(s"CREATE MATERIALIZED VIEW scan_control $policy AS $query")
    sql(s"CREATE MATERIALIZED VIEW $view $policy AS $query")
    sql(s"CREATE MATERIALIZED VIEW scan_totals AS $downstream")
    val before = mvDataVersion(view)
    sql("""INSERT INTO scan_history VALUES
          |('1',1,1,-1),('6',6,6,-1),('6',6,6,-1),(NULL,0,0,-2)""".stripMargin)
    SliceReadFs.files { refreshMv("scan_control") } shouldBe 9
    val gate = FeatureGate.SelectiveDeltaReadsEnabledKey
    spark.conf.set(gate, "true")
    try {
      // Two historical files plus the file shared by CDF discovery and replacement.
      SliceReadFs.files { refreshMv(view) } shouldBe 3
      assertMvCorrect(view, query)
      assertSigned(view, before, query)
      refreshMv("scan_totals")
      assertMvCorrect("scan_totals", downstream)

      sql("UPDATE scan_history SET k = NULL WHERE seq = 257")
      sql("DELETE FROM scan_history WHERE k = '6' AND seq = 1540")
      refreshMv(view)
      assertMvCorrect(view, query)
      refreshMv("scan_totals")
      assertMvCorrect("scan_totals", downstream)
      val old      = pinned.where("k = '1' OR k = '6'")
      val expected = raw.where("k = '1' OR k = '6'")
      old.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(old).count() shouldBe 0L
      val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(view))
      steps.count(_.stepName == "ordered_partition_repair") shouldBe 2
      steps.count(_.stepName == "selective_delta_reads") shouldBe 2
    } finally spark.conf.unset(gate)
  }

  it("reads the change file no more than a hash-only repair when exact history keys do not fit") {
    sql("CREATE TABLE scan_probe(k STRING, seq BIGINT) USING DELTA")
    sql("INSERT INTO scan_probe VALUES ('head', 1), ('tail', 2), (NULL, 3)")
    val query = """SELECT k AS owner, seq, ROW_NUMBER() OVER (PARTITION BY k ORDER BY seq) AS pos
                  |FROM scan_probe""".stripMargin
    val view       = "scan_probed"
    val totals     = "scan_probe_totals"
    val downstream = s"SELECT owner, COUNT(*) AS n, MAX(pos) AS hi FROM $view GROUP BY owner"
    Seq(view, "scan_hash").foreach(v => sql(s"CREATE MATERIALIZED VIEW $v REFRESH POLICY INCREMENTAL STRICT AS $query"))
    sql(s"CREATE MATERIALIZED VIEW $totals AS $downstream")
    val enabled =
      Map(FeatureGate.SelectiveDeltaReadsEnabledKey -> "true", FeatureGate.FileMembershipEnabledKey -> "true")
    def repair(): Unit = {
      val before = mvDataVersion(view)
      val stock  = SliceReadFs.counts { refreshMv("scan_hash") }
      val reads = MvCommandHelper.withSessionConf(spark, enabled) {
        SliceReadFs.counts { refreshMv(view) }
      }
      stock should not be empty
      reads shouldBe stock
      val steps = RefreshProfileCatalog
        .scanAll(spark)
        .filter(r => r.viewName.endsWith(view) && r.stepName == "selective_delta_reads")
      steps.last.detail shouldBe "fallback=literal_budget_or_encoding"
      assertMvCorrect(view, query)
      assertSigned(view, before, query)
      val prior = mvDataVersion(totals)
      refreshMv(totals)
      assertMvCorrect(totals, downstream)
      assertSigned(totals, prior, downstream)
    }

    sql("""INSERT INTO scan_probe SELECT
          |CASE WHEN id=1001 THEN 'tail' WHEN id=1000 THEN NULL ELSE 'head' END, -id FROM range(1002)""".stripMargin)
    repair()
    sql("INSERT INTO scan_probe VALUES (repeat('x',524),-1), ('head',-1), (NULL,-2)")
    repair()
  }

  it("learns unindexed histories in one pass, reopens the shard and never prunes uncovered or dense files") {
    sql("""CREATE TABLE scan_sparse(seq BIGINT, spread INT, k INT) USING DELTA
          |TBLPROPERTIES ('delta.dataSkippingNumIndexedCols'='1','delta.enableDeletionVectors'='true')""".stripMargin)
    // Every initial row group spans the requested keys, but each interior
    // owner actually occurs in only one file.
    spark
      .range(0L, 2048L, 1L, 8)
      .selectExpr(
        "id",
        "CAST(id % 8 AS INT)",
        "CASE WHEN id % 256 = 0 THEN -1 WHEN id % 256 = 1 THEN 99 WHEN id >= 256 THEN CAST(id DIV 256 AS INT) END"
      )
      .write
      .mode("append")
      .insertInto("scan_sparse")
    def history(key: String) =
      s"SELECT $key AS owner, seq, ROW_NUMBER() OVER (PARTITION BY $key ORDER BY seq) AS pos FROM scan_sparse"
    val query      = history("k")
    val view       = "scan_unindexed"
    val totals     = "scan_unindexed_totals"
    val downstream = s"SELECT owner, COUNT(*) AS n, MAX(pos) AS hi FROM $view GROUP BY owner"
    val policy     = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE MATERIALIZED VIEW scan_parent $policy AS $query")
    sql(s"CREATE MATERIALIZED VIEW scan_dense $policy AS ${history("spread")}")
    sql(s"CREATE MATERIALIZED VIEW $view $policy AS $query")
    sql(s"CREATE MATERIALIZED VIEW $totals AS $downstream")
    val gate = FeatureGate.FileMembershipEnabledKey
    def parent(): Map[String, Int] = {
      spark.conf.unset(gate)
      val files = SliceReadFs.counts { refreshMv("scan_parent") }
      spark.conf.set(gate, "true")
      files
    }
    def detail(name: String) = RefreshProfileCatalog
      .scanAll(spark)
      .filter(r => r.viewName.endsWith(name) && r.stepName == "delta_file_membership")
      .maxBy(_.profileTimestamp.getTime)
      .detail
    def repair(): Map[String, Int] = {
      val before = mvDataVersion(view)
      val files  = SliceReadFs.counts { refreshMv(view) }
      assertMvCorrect(view, query)
      assertSigned(view, before, query)
      val prior = mvDataVersion(totals)
      refreshMv(totals)
      assertMvCorrect(totals, downstream)
      assertSigned(totals, prior, downstream)
      files
    }
    spark.conf.set(FeatureGate.SelectiveDeltaReadsEnabledKey, "true")
    try {
      sql("INSERT INTO scan_sparse VALUES (-1,1,1),(-1,1,1)")
      val initial = parent()
      val cold    = repair()
      cold shouldBe initial
      cold.size shouldBe 9
      detail(view) shouldBe "mode=build;files=9;covered=0;selected=9;learned=9"
      SliceReadFs.counts { refreshMv("scan_dense") } shouldBe initial

      OpenIvmRocksDBRegistry.closeAll()
      sql("INSERT INTO scan_sparse VALUES (-3,1,3),(-3,1,3),(-2,1,NULL)")
      val baseline = parent()
      val warm     = repair()
      baseline.size shouldBe 10
      withClue(
        s"${detail(view)}; cold=${cold.values.toList}; parent=${baseline.values.toList}; reuse=${warm.values.toList}"
      ) {
        warm.size shouldBe 3
        warm shouldBe baseline.filter { case (file, _) => warm.contains(file) }
        // Spark 3.5 opens each stream twice, 4.1 once. The new file also supplies CDF keys.
        val opens = if (spark.version.startsWith("3.")) 2 else 1
        cold.values.sum shouldBe 10 * opens
        baseline.values.sum shouldBe 11 * opens
        warm.values.sum shouldBe 4 * opens
      }
      detail(view) shouldBe "mode=reuse;files=10;covered=9;selected=3;learned=1"
      SliceReadFs.counts { refreshMv("scan_dense") } shouldBe baseline
      detail("scan_dense") should startWith("mode=dense;")
      assertMvCorrect("scan_dense", history("spread"))

      sql("OPTIMIZE scan_sparse").collect()
      sql("INSERT INTO scan_sparse VALUES (-4,1,2)")
      val live = spark.table("scan_sparse").inputFiles.map(p => new Path(p).getName).toSet
      live.size shouldBe 2
      repair().keySet shouldBe live
      // A maintenance prefix uses the parent's logical before image. The
      // next physical cut must learn the compacted files, not pre-OPTIMIZE IDs.
      sql("INSERT INTO scan_sparse VALUES (-5,1,3)")
      repair().size shouldBe 3
      detail(view) shouldBe "mode=build;files=3;covered=0;selected=3;learned=3"

      sql("UPDATE scan_sparse SET k = NULL WHERE seq = 258")
      sql("DELETE FROM scan_sparse WHERE k = 3 AND seq = 778")
      assert(
        DeltaTableVersion.requireSnapshot(spark, "scan_sparse").allFiles.collect().exists(_.deletionVector != null)
      )
      repair()
      detail(view) shouldBe "mode=fallback;reason=layout"

      spark.range(0L, 33L, 1L, 33).selectExpr("id + 3000", "1", "2").write.mode("append").insertInto("scan_sparse")
      repair()
      detail(view) shouldBe "mode=fallback;reason=budget"
    } finally {
      spark.conf.unset(gate)
      spark.conf.unset(FeatureGate.SelectiveDeltaReadsEnabledKey)
    }
  }

  it("skips only absent key-only NOT IN inputs while retaining the ranked and default scans") {
    sql("CREATE TABLE scan_labels(id STRING, label STRING, revision INT) USING DELTA")
    sql(
      "CREATE TABLE scan_hints(id STRING, other INT) USING DELTA TBLPROPERTIES ('delta.dataSkippingNumIndexedCols'='0')"
    )
    sql("INSERT INTO scan_labels VALUES ('stable','unchanged',1)")
    spark
      .range(0L, 512L, 1L, 8)
      .selectExpr("concat('hint-', CAST(id DIV 64 AS STRING))", "CAST(id AS INT)")
      .write
      .mode("append")
      .insertInto("scan_hints")
    val query  = KeyedLookupCdfSpec.query("scan_labels", "scan_hints", "id NOT IN (SELECT id FROM latest)")
    val view   = "scan_membership"
    val parent = "scan_membership_parent"
    Seq(view, parent).foreach(v => sql(s"CREATE MATERIALIZED VIEW $v REFRESH POLICY INCREMENTAL STRICT AS $query"))
    val hints = spark.table("scan_hints").inputFiles.map(f => new Path(f).getName).toSet
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.SelectiveDeltaReadsEnabledKey -> "true")) {
      Seq("hint-1", "hint-3").zipWithIndex.foreach { case (key, round) =>
        sql(s"INSERT INTO scan_labels VALUES ('$key', 'ranked', 1)")
        val before = mvDataVersion(view)
        val base   = SliceReadFs.counts { refreshMv(parent) }
        val files = MvCommandHelper.withSessionConf(spark, Map(FeatureGate.FileMembershipEnabledKey -> "true")) {
          SliceReadFs.counts { refreshMv(view) }
        }
        assertMvCorrect(view, query)
        assertSigned(view, before, query)
        val steps   = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(view))
        val profile = steps.filter(_.stepName == "delta_file_membership").map(_.detail)
        withClue(s"$profile; before=${base.values.toList}, after=${files.values.toList}") {
          steps.count(_.stepName == "keyed_membership_partitions") shouldBe round + 1
          profile.size shouldBe round + 1
          if (round == 0) {
            profile.last shouldBe "mode=build;files=8;covered=0;selected=8;learned=8"
            files shouldBe base
          } else {
            profile.last shouldBe "mode=reuse;files=8;covered=8;selected=1;learned=0"
            files.filterNot(p => hints(p._1)) shouldBe base.filterNot(p => hints(p._1))
            val opens = if (spark.version.startsWith("3.")) 2 else 1
            (base.values.sum - files.values.sum) shouldBe 7 * opens
          }
        }
      }
    }
  }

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
