package org.openivm.spark.commands

import org.openivm.spark.common.{BatchVerdict, CdfChangeBatch, DeltaTableVersion, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class BoundedLeftJoinFactSpec extends IvmParitySpecBase("bounded-fact") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.profile.refresh"                -> "true",
    LeftJoinAffectedKeys.EnabledKey                -> "true",
    NestedLeftJoinAffectedKeys.PhysicalKeysEnabled -> "true",
    AppendOnlyProjection.EnabledKey                -> "true"
  )
  private val query = """
    SELECT f.id,f.item,l.label,p.description FROM default.sales f
      LEFT JOIN default.lookup_one l ON f.item=l.item
      LEFT JOIN default.lookup_two p ON l.label=p.label
  """
  it("pins a direct fact, handles lookup-only, append and retract rounds and propagates the exact bag") {
    sql("CREATE TABLE sales(id INT,item STRING) USING DELTA")
    sql("INSERT INTO sales VALUES (1,'a'),(1,'b'),(2,'missing'),(NULL,NULL)")
    sql("CREATE TABLE s1 USING DELTA AS SELECT * FROM VALUES ('a','x'),('a','x'),('b','y') AS t(item,label)")
    sql("CREATE TABLE s2 USING DELTA AS SELECT 'x' AS label,'x1' AS description")
    for ((mv, src) <- Seq("lookup_one" -> "s1", "lookup_two" -> "s2"))
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $src")
    sql(s"CREATE MATERIALIZED VIEW joined REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql("CREATE MATERIALIZED VIEW child REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM joined")
    def check(): Unit = {
      Seq("lookup_one", "lookup_two", "joined", "child").foreach(refreshMv)
      assertMvCorrect("joined", query)
      assertMvCorrect("child", query)
    }

    val meta     = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("joined")).get
    val source   = "default.sales"
    val identity = MvCommandHelper.deltaPhysicalIdentity(spark, source).get
    val start    = meta.changeWatermarks(source).encode.stripPrefix("v:").toLong
    sql("INSERT INTO sales VALUES (3,'a'),(2,'missing'),(2,'missing')")
    val batch = CdfChangeBatch(source, start, start + 1L)
    def capture(bindFiles: Boolean) = BoundedLeftJoinFact.capture(
      spark,
      meta,
      MvCommandHelper.metaName(meta.name),
      source,
      identity,
      Some(batch),
      Some(BatchVerdict.InsertOnly),
      bindSnapshotFiles = bindFiles
    )
    assert(!capture(bindFiles = false).filesBound)
    val pin      = capture(bindFiles = true)
    val original = spark.table(source).queryExecution.analyzed
    val plan     = pin.bind(original, _ => Some(source))
    val rows     = org.apache.spark.sql.openivm.StreamingDatasetAccess.ofRows(spark, plan)
    if (spark.version.startsWith("4.")) assert(pin.filesBound)
    sql("INSERT INTO sales VALUES (4,'c')")
    assert(rows.count() == 7L)
    assert(pin.changes.get.count() == 3L)
    intercept[IllegalArgumentException] {
      BoundedLeftJoinFact.capture(
        spark,
        meta,
        MvCommandHelper.metaName(meta.name),
        source,
        (identity._1, "other"),
        Some(batch),
        Some(BatchVerdict.InsertOnly),
        bindSnapshotFiles = true
      )
    }

    sql("INSERT INTO s2 VALUES ('y','y1'), ('y','y1')")
    check()
    sql("DELETE FROM s1 WHERE item='a'")
    check()
    sql("UPDATE sales SET item='b' WHERE id=2")
    sql("DELETE FROM sales WHERE item IS NULL")
    check()
    val steps = sql("SHOW OPENIVM REFRESH PROFILE")
      .where("view_name LIKE '%joined'")
      .select("step_name")
      .collect()
      .map(_.getString(0))
    steps.count(_ == RefreshEvidence.StepName) should be >= 3
    // The last round changes only the fact. Its view delta is the change, so it replaces no key.
    steps.count(_ == "left_join_pinned_fact") shouldBe 2
    steps.count(_ == "left_join_typed_keyed_replace") shouldBe 2
    steps.count(_ == "left_join_preserved_bag_apply") shouldBe 1
    steps.count(_ == "left_join_typed_append_facts") shouldBe 1
  }

  it("uses the projected fact value to replace every copy of a normalized lookup key") {
    sql("CREATE TABLE facts(k STRING, secondary STRING) USING DELTA")
    sql("INSERT INTO facts VALUES (' x','q'),('x','q'),('x','p'),('x','p'),(NULL,'p')")
    sql("CREATE TABLE labels(k STRING, name STRING) USING DELTA")
    sql("INSERT INTO labels VALUES ('s:x','one'),('s:x','one'),('t:q','Q')")
    sql("CREATE MATERIALIZED VIEW roles REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM labels")
    val text = """
      SELECT f.k AS raw_key, f.secondary, a.name AS primary_label, b.name AS secondary_label
      FROM facts f LEFT JOIN roles a ON a.k = concat('s:', trim(f.k))
      LEFT JOIN roles b ON concat('t:', trim(f.secondary)) = b.k
    """
    sql(s"CREATE MATERIALIZED VIEW decorated REFRESH POLICY INCREMENTAL STRICT AS $text")
    sql("CREATE MATERIALIZED VIEW decorated_child REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM decorated")
    def check(): Unit = {
      Seq("roles", "decorated", "decorated_child").foreach(refreshMv)
      assertMvCorrect("decorated", text)
      assertMvCorrect("decorated_child", text)
    }
    sql("INSERT INTO facts VALUES ('x','q'), (' y ','z'),(NULL,'p')")
    sql("DELETE FROM labels WHERE k = 's:x'")
    sql("INSERT INTO labels VALUES ('t:p','P'),('t:p','P')")
    check()
    sql("UPDATE facts SET k = 'x' WHERE k = ' y '")
    sql("DELETE FROM labels WHERE k = 't:p'")
    sql("INSERT INTO labels VALUES ('s:x','new')")
    check()
    val markers = sql("SHOW OPENIVM REFRESH PROFILE")
      .where("view_name LIKE '%decorated' AND step_name = 'left_join_projected_fact_key'")
    markers.count() shouldBe 2L
  }

  it("pins the direct fact across fact columns the view does not read and comments") {
    val mapped = "'delta.columnMapping.mode'='name', 'delta.minReaderVersion'='2', 'delta.minWriterVersion'='5'"
    sql(s"CREATE TABLE bfd_sales (id INT, item STRING, note STRING) USING DELTA TBLPROPERTIES ($mapped)")
    sql("INSERT INTO bfd_sales VALUES (1,'a','x'),(1,'b','y'),(2,'missing','z'),(NULL,NULL,NULL)")
    sql("CREATE TABLE bfd_s1 USING DELTA AS SELECT * FROM VALUES ('a','x'),('a','x'),('b','y') AS t(item,label)")
    sql("CREATE TABLE bfd_s2 USING DELTA AS SELECT 'x' AS label,'x1' AS description")
    for ((mv, src) <- Seq("bfd_lookup_one" -> "bfd_s1", "bfd_lookup_two" -> "bfd_s2"))
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $src")
    val joined = """
      SELECT f.id,f.item,l.label,p.description FROM default.bfd_sales f
        LEFT JOIN default.bfd_lookup_one l ON f.item=l.item
        LEFT JOIN default.bfd_lookup_two p ON l.label=p.label
    """
    sql(s"CREATE MATERIALIZED VIEW bfd_joined REFRESH POLICY INCREMENTAL STRICT AS $joined")
    def pinned = sql("SHOW OPENIVM REFRESH PROFILE")
      .where("view_name LIKE '%bfd_joined' AND step_name = 'left_join_pinned_fact'")
      .count()
    Seq(
      "ALTER TABLE bfd_sales CHANGE COLUMN item COMMENT 'documented by persist_docs'",
      "ALTER TABLE bfd_sales ADD COLUMNS (extra INT)",
      "ALTER TABLE bfd_sales RENAME COLUMN note TO note_renamed",
      "ALTER TABLE bfd_sales DROP COLUMN note_renamed"
    ).zipWithIndex.foreach { case (edit, round) =>
      val before = pinned
      sql(edit)
      sql(s"UPDATE bfd_sales SET id = id + 10 WHERE item = '${if (round % 2 == 0) "a" else "b"}'")
      sql(s"INSERT INTO bfd_s2 VALUES ('y','y$round')")
      Seq("bfd_lookup_one", "bfd_lookup_two", "bfd_joined").foreach(refreshMv)
      withClue(edit) {
        assertMvCorrect("bfd_joined", joined)
        pinned shouldBe before + 1
      }
    }
  }

  it("pins a preserved fact across an unsigned CDF overwrite that sets adaptive sizing") {
    val src = "bfd_adaptive_facts"
    sql(s"CREATE TABLE $src (id INT, item STRING) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    sql(s"INSERT INTO $src VALUES (1,'a'),(1,'a'),(9,NULL)")
    sql("CREATE TABLE bfd_adaptive_labels USING DELTA AS SELECT * FROM VALUES ('a',1),('b',2) AS t(item,k)")
    sql(
      "CREATE MATERIALIZED VIEW bfd_adaptive_lookup REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM bfd_adaptive_labels"
    )
    val view = "bfd_adaptive_join"
    val body = s"SELECT f.id,f.item,l.k FROM $src f LEFT JOIN bfd_adaptive_lookup l ON f.item=l.item"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body")
    val source = s"default.$src"
    val meta   = MvCatalog.lookupStored(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    val log    = DeltaTableVersion.registeredDeltaLogOption(spark, source).get
    val txn    = log.startTransaction(None, None)
    val start  = txn.snapshot.version
    val size   = org.openivm.spark.common.DeltaSourceChanges.AdaptiveFileSize
    txn.updateMetadata(txn.metadata.copy(configuration = txn.metadata.configuration.updated(size, "128m")))
    val after = "SELECT * FROM VALUES (2,'b'), (2,'b'), (7,NULL) AS t(id,item)"
    val end = txn.commit(
      PublishedTable.replace(txn, sql(after)),
      org.apache.spark.sql.delta.DeltaOperations.Write(org.apache.spark.sql.SaveMode.Overwrite)
    )
    val pin = BoundedLeftJoinFact.capture(
      spark,
      meta,
      MvCommandHelper.metaName(meta.name),
      source,
      MvCommandHelper.deltaPhysicalIdentity(spark, source).get,
      Some(CdfChangeBatch(source, start, end)),
      Some(BatchVerdict.Mutating),
      bindSnapshotFiles = true
    )
    val changes = pin.changes.get.select("id", "item", "_change_type")
    val images = sql("""SELECT * FROM VALUES (1,'a','delete'),(1,'a','delete'),(9,NULL,'delete'),
      (2,'b','insert'),(2,'b','insert'),(7,NULL,'insert') AS t(id,item,_change_type)""")
    changes.exceptAll(images).count() shouldBe 0L
    images.exceptAll(changes).count() shouldBe 0L
    val bound = pin.bind(spark.table(source).queryExecution.analyzed, _ => Some(source))
    val rows  = org.apache.spark.sql.openivm.StreamingDatasetAccess.ofRows(spark, bound)
    sql(s"INSERT INTO $src VALUES (8,'b')")
    rows.exceptAll(sql(after)).count() shouldBe 0L
    sql(after).exceptAll(rows).count() shouldBe 0L
    sql("INSERT INTO bfd_adaptive_labels VALUES ('b',3)")
    Seq("bfd_adaptive_lookup", view).foreach(refreshMv)
    assertMvCorrect(view, body)
  }

  it("refuses to pin a direct fact across a read column dropped and added again") {
    val mapped = "'delta.columnMapping.mode'='name', 'delta.minReaderVersion'='2', 'delta.minWriterVersion'='5'"
    sql(s"CREATE TABLE bfx_sales (id INT, item STRING) USING DELTA TBLPROPERTIES ($mapped)")
    sql("INSERT INTO bfx_sales VALUES (1,'a'),(2,'b')")
    sql("CREATE TABLE bfx_s1 USING DELTA AS SELECT * FROM VALUES ('a','x') AS t(item,label)")
    sql("CREATE MATERIALIZED VIEW bfx_lookup REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM bfx_s1")
    sql(
      "CREATE MATERIALIZED VIEW bfx_joined REFRESH POLICY INCREMENTAL STRICT AS " +
        "SELECT f.id,f.item,l.label FROM default.bfx_sales f LEFT JOIN default.bfx_lookup l ON f.item=l.item"
    )
    val meta     = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("bfx_joined")).get
    val source   = "default.bfx_sales"
    val identity = MvCommandHelper.deltaPhysicalIdentity(spark, source).get
    val start    = meta.changeWatermarks(source).encode.stripPrefix("v:").toLong
    sql("ALTER TABLE bfx_sales DROP COLUMN item")
    sql("ALTER TABLE bfx_sales ADD COLUMNS (item STRING)")
    sql("INSERT INTO bfx_sales VALUES (3,'a')")
    val end = DeltaTableVersion.deltaLogOption(spark, source).get.update().version
    intercept[IllegalArgumentException] {
      BoundedLeftJoinFact.capture(
        spark,
        meta,
        MvCommandHelper.metaName(meta.name),
        source,
        identity,
        Some(CdfChangeBatch(source, start, end)),
        Some(BatchVerdict.InsertOnly),
        bindSnapshotFiles = false
      )
    }
  }
}
