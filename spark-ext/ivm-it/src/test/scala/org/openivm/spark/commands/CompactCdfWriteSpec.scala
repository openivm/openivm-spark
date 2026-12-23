package org.openivm.spark.commands

import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CompactCdfWriteSpec extends IvmParitySpecBase("compact-cdf-write") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.shuffle.partitions"                      -> "8",
    "spark.databricks.delta.snapshotPartitions"         -> "8",
    FeatureGate.ProfileRefreshKey                       -> "true",
    "spark.openivm.refresh.windowSnapshotCache.enabled" -> "true"
  )
  it("limits a tagged union only when its files would trigger compaction") {
    sql("CREATE TABLE metric_inputs(tag STRING, n INT) USING DELTA")
    sql("INSERT INTO metric_inputs VALUES ('a',1),('a',1),('b',NULL)")
    val q = Seq.fill(6)("SELECT * FROM metric_inputs").mkString(" UNION ALL ")
    sql(s"CREATE MATERIALIZED VIEW metric_tags AS $q")
    val meta    = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("metric_tags")).get
    val session = spark.newSession()
    val enabled = "spark.databricks.delta.autoCompact.enabled"
    val files   = "spark.databricks.delta.autoCompact.minNumFiles"
    session.conf.set("spark.sql.shuffle.partitions", "8")
    val union = session.sql(q)
    def budget(): Int = {
      var cap    = 0
      val output = CompactCdfWrite.forTaggedUnion(union, meta)(n => cap = n)
      if (cap > 0) output.collect().toSeq should contain theSameElementsAs union.collect().toSeq
      cap
    }
    session.conf.set(files, "6")
    session.conf.set(enabled, "false")
    budget() shouldBe 0
    session.conf.set(enabled, "true")
    val measured = DeltaTableVersion.deltaLogOption(spark, "metric_inputs").get.update().checksumOpt.isDefined
    budget() shouldBe (if (measured) 4 else 0)
    session.conf.set(files, "100")
    budget() shouldBe 0
    session.conf.get("spark.sql.shuffle.partitions") shouldBe "8"
  }

  it("merges the light inputs of a tagged union before it merges files of a dense one") {
    sql("CREATE TABLE dense_cells(tag STRING, id BIGINT) USING DELTA")
    sql("CREATE TABLE light_cells(tag STRING, id BIGINT) USING DELTA")
    sql("INSERT INTO dense_cells SELECT 'grid', id FROM range(0, 40000, 1, 4)")
    sql("INSERT INTO light_cells SELECT 'light', id FROM range(0, 8, 1, 8)")
    val q = "SELECT * FROM light_cells UNION ALL SELECT * FROM dense_cells"
    sql(s"CREATE MATERIALIZED VIEW packed_cells AS $q")
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("packed_cells")).get
    val inputs =
      Seq("light_cells", "dense_cells").map(name => DeltaTableVersion.deltaLogOption(spark, name).get.update())
    inputs.map(_.numOfFiles) shouldBe Seq(8L, 4L)
    val session = spark.newSession()
    session.conf.set("spark.sql.shuffle.partitions", "8")
    session.conf.set("spark.databricks.delta.autoCompact.enabled", "true")
    // Scan every file in its own task, as with many cores.
    session.conf.set("spark.sql.files.minPartitionNum", "32")
    val union = session.sql(q)
    // The reported writers, and the rows of each task that would really run.
    def packed(threshold: Int): (Int, Seq[Int]) = {
      session.conf.set("spark.databricks.delta.autoCompact.minNumFiles", threshold.toString)
      var writers = 0
      val output  = CompactCdfWrite.forTaggedUnion(union, meta)(n => writers = n)
      output.exceptAll(union).take(1) shouldBe empty
      union.exceptAll(output).take(1) shouldBe empty
      writers -> output.rdd.mapPartitions(rows => Iterator(rows.size)).collect().toSeq
    }
    val dense = Seq.fill(4)(10000)
    packed(13) shouldBe (0 -> (Seq.fill(8)(1) ++ dense))
    if (inputs.forall(_.checksumOpt.isDefined)) {
      packed(12) shouldBe (8 -> (Seq.fill(4)(2) ++ dense))
      packed(6) shouldBe (5  -> (8 +: dense))
      // The dense files alone use up this limit, so the plain cap applies.
      packed(5) shouldBe (4 -> Seq(3, 3, 10002, 30000))
    }
  }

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
      CompactCdfWrite(sql(query), Some((_, n) => bytes = Some(n)))(_ => ())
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

  it("groups a small nested pivot through a view only when every level is exact") {
    sql("CREATE TABLE offers(k INT, tier STRING, v INT) USING DELTA")
    sql("INSERT INTO offers VALUES (1,'a',1),(1,'a',2),(1,'b',4),(NULL,'b',NULL)")
    sql("CREATE VIEW offer_input AS SELECT * FROM offers")
    val measured = DeltaTableVersion.deltaLogOption(spark, "offers").get.update().checksumOpt.isDefined
    def pivot(inner: String, outer: String) =
      s"SELECT k, $outer AS result FROM (SELECT k, tier, $inner AS x FROM offer_input GROUP BY k,tier) g GROUP BY k"
    val query             = pivot("max(v)", "min(x)")
    var labels            = List.empty[String]
    def hinted(q: String) = CompactCdfWrite(sql(q), Some((label, _) => labels = label :: labels))(_ => ())
    val output            = hinted(query)
    labels shouldBe (if (measured) List("coalesced_group_extrema") else Nil)
    output.collect().toSeq should contain theSameElementsAs sql(query).collect().toSeq
    labels = Nil
    hinted(pivot("first(v)", "max(x)"))
    hinted(pivot("min(v)", "sum(x)"))
    hinted(pivot("max(cast(v as double))", "count(x)"))
    labels shouldBe empty
  }

  it("uses a single match per key for bounded EXISTS chains including null-safe checks") {
    import org.apache.spark.sql.catalyst.optimizer.{PullupCorrelatedPredicates, RewritePredicateSubquery}
    import org.apache.spark.sql.openivm.StreamingDatasetAccess
    sql("CREATE TABLE membership_input(id INT, a INT, b INT) USING DELTA")
    sql("INSERT INTO membership_input VALUES (1,1,NULL),(1,1,NULL),(2,NULL,3),(3,4,9)")
    sql("CREATE TABLE membership_keys(k INT) USING DELTA")
    sql("INSERT INTO membership_keys VALUES (1),(1),(NULL),(NULL),(3)")
    val q = """SELECT id, EXISTS (SELECT 1 FROM membership_keys l WHERE l.k = f.a) a,
      | EXISTS (SELECT 1 FROM membership_keys r WHERE r.k <=> f.b) b FROM membership_input f""".stripMargin
    var labels = List.empty[String]
    def hinted(query: String) = {
      labels = Nil
      val plan = RewritePredicateSubquery(PullupCorrelatedPredicates(sql(query).queryExecution.analyzed))
      CompactCdfWrite(StreamingDatasetAccess.ofRows(spark, plan), Some((step, _) => labels = step :: labels))(_ => ())
    }
    val actual = hinted(q)
    actual.collect().toSeq should contain theSameElementsAs sql(q).collect().toSeq
    val tables = Seq("membership_input", "membership_keys")
    val measured =
      tables.forall(name => DeltaTableVersion.deltaLogOption(spark, name).get.update().checksumOpt.isDefined)
    labels shouldBe (if (measured) List("coalesced_membership") else Nil)
    hinted(q.replace("l.k = f.a", "l.k = f.a AND l.k < f.id"))
    labels shouldBe empty
    val option = "spark.sql.files.openCostInBytes"
    val saved  = spark.conf.get(option)
    try {
      spark.conf.set(option, "1")
      hinted(q)
      labels shouldBe empty
    } finally spark.conf.set(option, saved)
  }

  it("coalesces small owner probes while preserving NULL keys and both change images") {
    sql("CREATE TABLE probe_owners(k INT, v INT) USING DELTA")
    sql("INSERT INTO probe_owners VALUES (1,9),(1,3),(2,5),(NULL,4),(3,7)")
    sql("CREATE TABLE probe_changes(k INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql("INSERT INTO probe_changes VALUES (1),(NULL),(NULL)")
    sql("UPDATE probe_changes SET k=2 WHERE k=1")
    val query = """SELECT DISTINCT k,v FROM (
      | SELECT k,MIN(v) AS v FROM probe_owners GROUP BY k
      |) owners LEFT SEMI JOIN table_changes('probe_changes', 1, 2) d ON owners.k <=> d.k""".stripMargin
    val keys   = sql(query)
    val packed = CompactCdfWrite.forLookupKeys(keys)
    if (spark.version.startsWith("4.")) assert(packed.isDefined)
    packed.foreach { frame =>
      frame.collect().toSeq should contain theSameElementsAs keys.collect().toSeq
      assert(frame.queryExecution.analyzed.exists {
        case a: org.apache.spark.sql.catalyst.plans.logical.Aggregate =>
          a.child.isInstanceOf[org.apache.spark.sql.catalyst.plans.logical.Repartition]
        case _ => false
      })
    }
    CompactCdfWrite.forLookupKeys(sql(query.replace("MIN(v)", "SUM(CAST(v AS DOUBLE))"))) shouldBe None
    CompactCdfWrite.forLookupKeys(
      sql(query.replace("LEFT SEMI JOIN", "INNER JOIN").replace("DISTINCT k", "DISTINCT owners.k"))
    ) shouldBe None
    val lookup = """SELECT owners.k FROM probe_owners owners
      | LEFT SEMI JOIN table_changes('probe_changes', 1, 2) d ON owners.k <=> d.k""".stripMargin
    val owners = sql(lookup + " UNION ALL " + lookup.replace("<=>", "="))
    val union  = CompactCdfWrite.forUnionLookupKeys(owners)
    if (spark.version.startsWith("4.")) assert(union.isDefined)
    union.foreach { frame =>
      frame.collect().toSeq should contain theSameElementsAs owners.collect().toSeq
      assert(frame.queryExecution.analyzed.collect {
        case j: org.apache.spark.sql.catalyst.plans.logical.Join
            if j.joinType == org.apache.spark.sql.catalyst.plans.Inner =>
          j
      }.size == 2)
    }
    CompactCdfWrite.forUnionLookupKeys(sql(lookup.replace("<=>", ">="))) shouldBe None
    val advisory = "spark.sql.adaptive.advisoryPartitionSizeInBytes"
    val previous = spark.conf.getOption(advisory)
    try {
      spark.conf.set(advisory, "1")
      CompactCdfWrite.forUnionLookupKeys(owners) shouldBe None
    } finally previous.fold(spark.conf.unset(advisory))(spark.conf.set(advisory, _))
    val option = "spark.sql.files.openCostInBytes"
    val saved  = spark.conf.get(option)
    try {
      spark.conf.set(option, "1")
      CompactCdfWrite.forLookupKeys(keys) shouldBe None
    } finally spark.conf.set(option, saved)
    spark.conf.get("spark.sql.shuffle.partitions") shouldBe "8"
  }

  it("limits final writers only for a complete window with one non-null matching lookup") {
    sql("CREATE TABLE owners_by_day(day INT, k INT) USING DELTA")
    sql("CREATE TABLE lookup_values(k INT, id INT) USING DELTA")
    sql("INSERT INTO owners_by_day VALUES (1,1),(2,2),(3,3),(4,NULL)")
    sql("INSERT INTO lookup_values VALUES (1,8),(1,NULL),(2,9),(2,10),(NULL,11)")
    val q = """WITH hits AS (
      |  SELECT o.day, l.id AS entity, COUNT(l.id) OVER (PARTITION BY o.day) AS n
      |  FROM owners_by_day o LEFT JOIN lookup_values l ON o.k <=> l.k
      |) SELECT day,entity,COUNT(*) AS rows FROM hits
      |WHERE entity IS NOT NULL AND n = 1 GROUP BY day,entity""".stripMargin
    def compact(query: String) = {
      val input  = sql(query)
      var count  = Option.empty[Int]
      val output = CompactCdfWrite(input)(n => count = Some(n))
      if (query == q) output.collect().toSeq should contain theSameElementsAs input.collect().toSeq
      count
    }
    val measured = Seq("owners_by_day", "lookup_values").forall { name =>
      DeltaTableVersion.deltaLogOption(spark, name).get.update().checksumOpt.isDefined
    }
    compact(q) shouldBe (if (measured) Some(1) else None)
    compact(q.replace("entity IS NOT NULL AND ", "")) shouldBe None
    compact(q.replace("entity IS NOT NULL", "day IS NOT NULL")) shouldBe None
    compact(q.replace("n = 1", "n >= 1")) shouldBe None
    compact(q.replace("o.day)", "o.day ORDER BY l.id)")) shouldBe None
    compact(q.replace("BY o.day)", "BY o.day, l.id)")) shouldBe None
    compact(q.replace("COUNT(l.id)", "COUNT(l.k)")) shouldBe None
  }

  private def plannedWindow(q: String) = {
    var hint   = Option.empty[(String, Long)]
    val result = CompactCdfWrite(sql(q), Some((label, n) => hint = Some(label -> n)))(_ => ())
    (hint, result)
  }

  it("shrinks joined ranks only when every right side has at most one match") {
    sql("CREATE TABLE deliveries(k INT, t INT, v STRING) USING DELTA")
    sql("INSERT INTO deliveries VALUES (1,1,'a'),(1,2,'b'),(2,2,'b'),(NULL,2,'c')")
    val rank = "(SELECT *,row_number() OVER (PARTITION BY k ORDER BY t DESC) rn FROM deliveries)"
    val pair = s"""SELECT a.k,a.t,b.v FROM $rank a
      | LEFT JOIN $rank b ON a.k <=> b.k AND b.rn = 1 WHERE a.rn=1""".stripMargin
    val (hit, result) = plannedWindow(pair)
    val size = DeltaTableVersion.deltaLogOption(spark, "deliveries").get.update().checksumOpt.map(_.tableSizeBytes)
    hit shouldBe size.map(n => "coalesced_window_rank" -> (2L * n))
    val order = org.apache.spark.sql.functions.col("k").asc_nulls_last
    result.orderBy(order).collect().toSeq shouldBe sql(pair).orderBy(order).collect().toSeq
    plannedWindow(pair.replace("b.rn = 1", "b.rn <= 2"))._1 shouldBe None
    plannedWindow(pair.replace("a.k <=> b.k", "a.t = b.t"))._1 shouldBe None
    plannedWindow(pair.replace("b.rn = 1", "a.rn = 1"))._1 shouldBe None
    plannedWindow(pair.replace("row_number()", "rank()"))._1 shouldBe None
    val option = "spark.sql.files.openCostInBytes"
    val saved  = spark.conf.get(option)
    try {
      size.foreach { n =>
        spark.conf.set(option, n.toString)
        plannedWindow(pair)._1 shouldBe None
      }
    } finally spark.conf.set(option, saved)
  }

  it("bounds interval lookups and preserves overlaps from leading NULL dates") {
    sql("CREATE TABLE timeline(k INT,t INT) USING DELTA")
    sql("INSERT INTO timeline VALUES (1,NULL),(1,NULL),(1,3),(1,7),(2,5)")
    val q = """WITH spans AS (
              | SELECT k, CASE WHEN ROW_NUMBER() OVER (PARTITION BY k ORDER BY t)=1 THEN 0 ELSE t END AS lo,
              |        COALESCE(LEAD(t) OVER (PARTITION BY k ORDER BY t),100) AS hi FROM timeline
              |)
              |SELECT a.k,a.t,b.lo,b.hi FROM timeline a LEFT JOIN spans b
              |ON a.k=b.k AND a.t>=b.lo AND a.t<b.hi""".stripMargin
    val (hit, result) = plannedWindow(q)
    val bytes = DeltaTableVersion.deltaLogOption(spark, "timeline").get.update().checksumOpt.map(_.tableSizeBytes)
    hit shouldBe bytes.map(n => "coalesced_window_history" -> (2L * n))
    val rows = result.collect().toSeq
    rows should contain theSameElementsAs sql(q).collect().toSeq
    rows.count(r => !r.isNullAt(1) && r.getInt(1) == 7) shouldBe 2
    plannedWindow(q.replace("LEAD(t)", "LEAD(t, 2)"))._1 shouldBe None
    plannedWindow(q.replace("a.t<b.hi", "a.t<=b.hi"))._1 shouldBe None
    plannedWindow(q.replace("a.k=b.k", "a.k=b.hi"))._1 shouldBe None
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

  it("packs a small left-join suffix before its global rank and preserves every copy") {
    sql("CREATE TABLE rank_changes(k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO rank_changes VALUES (1,1),(2,2),(NULL,4)")
    sql("CREATE TABLE rank_details(k INT, x STRING) USING DELTA")
    sql("INSERT INTO rank_details VALUES (1,'a'),(1,'b'),(NULL,'c')")
    val query = """SELECT k, v, CAST('old' AS STRING) AS x FROM rank_changes WHERE v=2
                  |UNION ALL
                  |SELECT c.k, c.v, d.x FROM rank_changes c LEFT JOIN rank_details d
                  | ON c.k <=> d.k WHERE c.v<>2""".stripMargin
    val plan   = sql(query)
    val packed = CompactCdfWrite.forRankedSuffix(plan)
    val measured = Seq("rank_changes", "rank_details").forall { name =>
      DeltaTableVersion.deltaLogOption(spark, name).get.update().checksumOpt.isDefined
    }
    (packed eq plan) shouldBe !measured
    val keys   = Seq("k", "v", "x").map(org.apache.spark.sql.functions.col)
    val sorted = packed.orderBy(keys: _*).collect().toSeq
    sorted should have size 4
    sorted shouldBe plan.orderBy(keys: _*).collect().toSeq
    for (q <- Seq(query.replace("LEFT JOIN", "INNER JOIN"), query.replace("c.k <=> d.k", "c.k > d.k"))) {
      val other = sql(q)
      (CompactCdfWrite.forRankedSuffix(other) eq other) shouldBe true
    }
    val key = "spark.sql.files.openCostInBytes"
    val old = spark.conf.get(key)
    try {
      spark.conf.set(key, "1")
      (CompactCdfWrite.forRankedSuffix(plan) eq plan) shouldBe true
    } finally spark.conf.set(key, old)
    spark.conf.get("spark.sql.shuffle.partitions") shouldBe "8"
  }

  it("packs a ranked count of flags but keeps floating-point sums distributed") {
    sql("CREATE TABLE rank_flags(k INT, attempt INT, failed BOOLEAN) USING DELTA")
    sql("INSERT INTO rank_flags VALUES (1,1,true),(1,2,false),(1,3,true),(NULL,1,true),(2,3,NULL)")
    val flag = "CASE WHEN failed THEN 1 ELSE 0 END"
    def query(value: String) = {
      val grouped = s"SELECT k,attempt,SUM($value) AS n FROM rank_flags GROUP BY k,attempt"
      sql(s"""SELECT k,attempt,n,0 AS pos FROM ($grouped) WHERE k=2
             |UNION ALL
             |SELECT f.k,f.attempt,f.n,history.pos FROM ($grouped) f
             |LEFT JOIN (
             | SELECT k,attempt,ROW_NUMBER() OVER (PARTITION BY k ORDER BY attempt) AS pos
             | FROM ($grouped) WHERE n>0
             |) history ON f.k <=> history.k AND f.attempt=history.attempt
             |WHERE f.k IS NULL OR f.k<>2""".stripMargin)
    }
    val input    = query(flag)
    val packed   = CompactCdfWrite.forRankedSuffix(input)
    val measured = DeltaTableVersion.deltaLogOption(spark, "rank_flags").get.update().checksumOpt.isDefined
    (packed eq input) shouldBe !measured
    packed.collect().toSeq should contain theSameElementsAs input.collect().toSeq
    val inexact = query(s"CAST(($flag) AS DOUBLE)")
    (CompactCdfWrite.forRankedSuffix(inexact) eq inexact) shouldBe true
  }

  it("packs lookups after a grouped average while preserving how the input is reduced before ranking") {
    import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Repartition}

    sql("CREATE TABLE rank_means(k INT, v DOUBLE) USING DELTA")
    sql("INSERT INTO rank_means VALUES (1,0.1),(1,0.2),(2,0.4),(NULL,0.8)")
    val rows = sql("""SELECT k,v FROM rank_means WHERE k=2
                     |UNION ALL
                     |SELECT g.k,g.v FROM (SELECT k,AVG(v) AS v FROM rank_means GROUP BY k) g
                     |LEFT JOIN rank_means d ON g.k <=> d.k""".stripMargin)
    val packed   = CompactCdfWrite.forRankedSuffix(rows)
    val measured = DeltaTableVersion.deltaLogOption(spark, "rank_means").get.update().checksumOpt.isDefined
    (packed eq rows) shouldBe !measured
    val plan = packed.queryExecution.analyzed
    plan.collect { case a: Aggregate => a.child.exists(_.isInstanceOf[Repartition]) } shouldBe Seq(false)
    packed.collect().toSeq should contain theSameElementsAs rows.collect().toSeq
  }
}
