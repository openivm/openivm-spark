package org.openivm.spark.streaming

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{MvCatalog, StreamingDependencyCatalog}
import org.scalatest.funspec.AnyFunSpec

class LocalDependencyCascadeSpec extends AnyFunSpec with StreamingSqlTestSupport {
  Seq("direct", "cascade", "rebuild").foreach { operation =>
    it(s"retains an external replacement at the registered location during local $operation cleanup") {
      val db = s"local_${operation}_db"
      val p  = s"local_${operation}_parent"
      spark.sql(s"CREATE DATABASE $db")
      createDeltaSource(s"${p}_src", "id INT")
      insertRows(s"${p}_src", "(1)")
      process(createStreamingSql(s"CREATE STREAMING TABLE $p AS SELECT id FROM STREAM ${p}_src"))
      spark.sql(s"CREATE MATERIALIZED VIEW $db.m AS SELECT id FROM default.$p").collect()
      spark.sql(s"CREATE MATERIALIZED VIEW $db.n AS SELECT id FROM $db.m").collect()
      val child = MvCatalog.lookupStored(spark, TableIdentifier("n", Some(db))).get
      if (operation == "cascade")
        MvCatalog.upsert(spark, child.copy(properties = child.properties - StreamingDependencyWitness.SourcesKey))
      val name = TableIdentifier("m", Some(db))
      val path = new Path(MvCatalog.lookupStored(spark, name).get.location)
      spark.sql(s"DROP TABLE $db.m")
      val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
      fs.rename(path, new Path(path.getParent, path.getName + "_old")) shouldBe true
      DeltaLog.clearCache()
      spark.sql(s"CREATE TABLE $db.m USING DELTA LOCATION '$path' AS SELECT 42 AS id").collect()
      if (operation == "rebuild") {
        spark.sql(s"CREATE MATERIALIZED VIEW $db.z AS SELECT id FROM default.$p").collect()
        val rebuild = s"CREATE STREAMING TABLE $p OPTIONS ('onQueryChange'='rebuild') " +
          s"AS SELECT id + 1 AS id FROM STREAM ${p}_src"
        Seq("n", "z").foreach { table =>
          val failure = new IllegalStateException(s"before $table cleanup")
          StreamingTableManager.setBeforeCascadeDropHookForTesting(t => if (t.name.last == table) throw failure)
          try intercept[IllegalStateException](spark.sql(rebuild).collect()) shouldBe failure
          finally StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => ())
        }
        MvCatalog.lookupStored(spark, name) shouldBe empty
        process(createStreamingSql(rebuild))
        spark.catalog.tableExists(s"$db.z") shouldBe false
        assertFramesBagEqual(spark.table(p), spark.sql("SELECT 2 AS id"))
      } else
        spark
          .sql(if (operation == "direct") s"DROP MATERIALIZED VIEW $db.m CASCADE" else s"DROP STREAMING TABLE $p")
          .collect()
      MvCatalog.lookupStored(spark, name) shouldBe empty
      MvCatalog.lookupStored(spark, child.name) shouldBe empty
      spark.catalog.tableExists(s"$db.n") shouldBe false
      assertFramesBagEqual(spark.table(s"$db.m"), spark.sql("SELECT 42 AS id"))
    }
  }

  it("allows local legacy leaf cleanup without requiring its missing parent storage") {
    spark.sql("CREATE DATABASE local_leaf")
    createDeltaSource("local_leaf_src", "id INT")
    insertRows("local_leaf_src", "(1)")
    spark.sql("CREATE MATERIALIZED VIEW local_leaf.p AS SELECT id FROM default.local_leaf_src").collect()
    spark.sql("CREATE MATERIALIZED VIEW local_leaf.m AS SELECT id FROM local_leaf.p").collect()
    val leaf = MvCatalog.lookupStored(spark, TableIdentifier("m", Some("local_leaf"))).get
    MvCatalog.upsert(spark, leaf.copy(properties = leaf.properties - StreamingDependencyWitness.SourcesKey))
    val parent = MvCatalog.lookupStored(spark, TableIdentifier("p", Some("local_leaf"))).get
    val path   = new Path(parent.location)
    val fs     = path.getFileSystem(spark.sessionState.newHadoopConf())
    fs.rename(path, new Path(path.getParent, path.getName + "_old")) shouldBe true
    DeltaLog.clearCache()
    spark.sql("DROP MATERIALIZED VIEW local_leaf.m").collect()
    spark.catalog.tableExists("local_leaf.m") shouldBe false
    MvCatalog.lookupStored(spark, leaf.name) shouldBe empty
    MvCatalog.lookupStored(spark, parent.name) shouldBe Some(parent)
  }

  Seq("new", "legacy").foreach { mode =>
    it(s"follows a qualified stream through a $mode local edge instead of a shadowing MV") {
      val p  = s"local_${mode}_p"
      val db = s"local_${mode}_db"
      val m  = s"local_${mode}_m"
      val c  = s"local_${mode}_c"
      spark.sql(s"CREATE DATABASE $db")
      createDeltaSource(s"${p}_src", "id INT")
      insertRows(s"${p}_src", "(1)")
      spark.sql(s"CREATE MATERIALIZED VIEW $p AS SELECT id + 1 AS id FROM ${p}_src").collect()
      process(createStreamingSql(s"CREATE STREAMING TABLE $db.$p AS SELECT id FROM STREAM ${p}_src"))
      spark.sql(s"CREATE MATERIALIZED VIEW $m AS SELECT id FROM $db.$p").collect()
      process(createStreamingSql(s"CREATE STREAMING TABLE $c AS SELECT id FROM STREAM $m"))
      if (mode == "legacy") {
        val meta = MvCatalog.lookup(spark, TableIdentifier(m)).get
        MvCatalog.upsert(spark, meta.copy(properties = meta.properties - StreamingDependencyWitness.SourcesKey))
        spark.sql(s"DROP STREAMING TABLE $db.$p").collect()
      } else {
        process(
          createStreamingSql(
            s"CREATE STREAMING TABLE $db.$p OPTIONS ('onQueryChange'='rebuild') " +
              s"AS SELECT id + 10 AS id FROM STREAM ${p}_src"
          )
        )
        assertFramesBagEqual(spark.table(s"$db.$p"), spark.sql("SELECT 11 AS id"))
      }
      Seq(m, c).foreach(name => spark.catalog.tableExists(name) shouldBe false)
      assertFramesBagEqual(spark.table(p), spark.sql("SELECT 2 AS id"))
    }
  }

  it("discovers aliases of nested local streaming and materialized generations") {
    createDeltaSource("local_alias_src", "id INT")
    insertRows("local_alias_src", "(1)")
    spark.sql("CREATE MATERIALIZED VIEW local_alias_a AS SELECT id FROM local_alias_src").collect()
    process(createStreamingSql("CREATE STREAMING TABLE local_alias_b AS SELECT id FROM STREAM local_alias_a"))
    Seq("local_alias_b", "local_alias_c").zip(Seq("local_alias_c", "local_alias_d")).foreach { case (source, child) =>
      val path = spark.sql(s"DESCRIBE DETAIL $source").select("location").head().getString(0)
      spark.sql(s"CREATE TABLE ${source}_alias USING DELTA LOCATION '$path'").collect()
      spark.sql(s"CREATE MATERIALIZED VIEW $child AS SELECT id FROM ${source}_alias").collect()
    }
    spark.sql("DROP MATERIALIZED VIEW local_alias_a CASCADE").collect()
    Seq("local_alias_b", "local_alias_c", "local_alias_d").foreach(name =>
      spark.catalog.tableExists(name) shouldBe false
    )
  }

  it("finishes a local reset after the child disappeared before journal progress") {
    createDeltaSource("local_gap_src", "id INT")
    insertRows("local_gap_src", "(1)")
    process(createStreamingSql("CREATE STREAMING TABLE local_gap_p AS SELECT id FROM STREAM local_gap_src"))
    process(createStreamingSql("CREATE STREAMING TABLE local_gap_c AS SELECT id FROM STREAM local_gap_p"))
    val rebuild = "CREATE STREAMING TABLE local_gap_p OPTIONS ('onQueryChange'='rebuild') " +
      "AS SELECT id + 1 AS id FROM STREAM local_gap_src"
    val failure = new IllegalStateException("before child DROP")
    StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => throw failure)
    try intercept[IllegalStateException](spark.sql(rebuild).collect()) shouldBe failure
    finally StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => ())
    spark.sql("DROP STREAMING TABLE local_gap_c").collect()
    process(createStreamingSql(rebuild))
    assertFramesBagEqual(spark.table("local_gap_p"), spark.sql("SELECT 2 AS id"))
    spark.catalog.tableExists("local_gap_c") shouldBe false
  }

  it("replays a local reset without requiring a surviving co-parent's storage") {
    createDeltaSource("local_shared_src", "id INT")
    insertRows("local_shared_src", "(1)")
    Seq("local_shared_p", "local_shared_q").foreach { name =>
      process(createStreamingSql(s"CREATE STREAMING TABLE $name AS SELECT id FROM STREAM local_shared_src")).stop()
    }
    process(
      createStreamingSql(
        "CREATE STREAMING TABLE local_shared_c AS SELECT id FROM STREAM local_shared_p " +
          "UNION ALL SELECT id FROM STREAM local_shared_q"
      )
    )
    val rebuild = "CREATE STREAMING TABLE local_shared_p OPTIONS ('onQueryChange'='rebuild') " +
      "AS SELECT id + 1 AS id FROM STREAM local_shared_src"
    val failure = new IllegalStateException("before shared child DROP")
    StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => throw failure)
    try intercept[IllegalStateException](spark.sql(rebuild).collect()) shouldBe failure
    finally StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => ())
    def coParent = StreamingTableMetadata.resolveDeltaTarget(spark, Seq("local_shared_q"), requireTableIdMarker = true)
    val original = coParent
    val q        = new Path(original.dataPath)
    val fs       = q.getFileSystem(spark.sessionState.newHadoopConf())
    val saved    = new Path(q.getParent, q.getName + "_saved")
    fs.rename(q, saved) shouldBe true
    process(createStreamingSql(rebuild))
    spark.catalog.tableExists("local_shared_c") shouldBe false
    fs.exists(q) shouldBe false
    fs.rename(saved, q) shouldBe true
    coParent shouldBe original
    assertFramesBagEqual(spark.table("local_shared_q"), spark.sql("SELECT 1 AS id"))
    assertFramesBagEqual(spark.table("local_shared_p"), spark.sql("SELECT 2 AS id"))
  }

  it("keeps local missing DROP IF EXISTS a no-op with a residual dependency row") {
    createDeltaSource("local_missing_src", "id INT")
    insertRows("local_missing_src", "(1)")
    process(createStreamingSql("CREATE STREAMING TABLE local_missing AS SELECT id FROM STREAM local_missing_src"))
      .stop()
    val target = StreamingTableMetadata.resolveDeltaTarget(spark, Seq("local_missing"), requireTableIdMarker = true)
    val record = StreamingDependencyCatalog.lookup(spark, target.identity).get
    spark.sql("DROP TABLE local_missing").collect()
    spark.sql("DROP STREAMING TABLE IF EXISTS local_missing").collect()
    StreamingDependencyCatalog.lookup(spark, target.identity) shouldBe Some(record)
  }
}

class ManagedTableCascadeSpec extends AnyFunSpec with StreamingSqlTestSupport {

  describe("managed streaming and materialized table cascades") {
    it("resumes a local mixed cascade from a journal predating parent bindings") {
      createDeltaSource("managed_local_src", "id INT")
      insertRows("managed_local_src", "(1)")
      process(createStreamingSql("CREATE STREAMING TABLE managed_local_p AS SELECT id FROM STREAM managed_local_src"))
      spark.sql("CREATE MATERIALIZED VIEW managed_local_m AS SELECT id FROM managed_local_p").collect()
      process(createStreamingSql("CREATE STREAMING TABLE managed_local_c AS SELECT id FROM STREAM managed_local_m"))
      val root = StreamingTableMetadata.resolveDeltaTarget(spark, Seq("managed_local_p"), requireTableIdMarker = true)
      val rebuild = "CREATE STREAMING TABLE managed_local_p OPTIONS ('onQueryChange'='rebuild') " +
        "AS SELECT id + 2 AS id FROM STREAM managed_local_src"
      val failure = new IllegalStateException("interrupted before first descendant")
      StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => throw failure)
      try intercept[IllegalStateException](spark.sql(rebuild).collect()) shouldBe failure
      finally StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => ())

      val mapper = new ObjectMapper()
      Seq(
        StreamingTableMetadata.resetIntentPath(spark, root),
        StreamingTableMetadata.resetIndexPath(spark, root.identity)
      ).foreach { path =>
        val fs    = path.getFileSystem(spark.sessionState.newHadoopConf())
        val json  = mapper.readTree(StreamingTableMetadata.readText(fs, path))
        val nodes = json.get("descendants").elements()
        while (nodes.hasNext) nodes.next().asInstanceOf[ObjectNode].remove("dependencySources")
        StreamingTableMetadata.writeReplacingAtomically(spark, path, mapper.writeValueAsBytes(json))
      }
      process(createStreamingSql(rebuild))
      assertFramesBagEqual(spark.table("managed_local_p"), spark.sql("SELECT 3 AS id"))
      Seq("managed_local_c", "managed_local_m").foreach(name => spark.catalog.tableExists(name) shouldBe false)
      StreamingTableMetadata.pendingResetIntent(spark, root.identity) shouldBe empty
    }

    it("drops transitive materialized-view descendants before their upstream MV") {
      createDeltaSource("managed_mv_chain_source", "id INT, value STRING")
      insertRows("managed_mv_chain_source", "(1, 'one')")
      spark
        .sql(
          "CREATE MATERIALIZED VIEW managed_mv_chain_a AS " +
            "SELECT id, value FROM managed_mv_chain_source"
        )
        .collect()
      spark
        .sql(
          "CREATE MATERIALIZED VIEW managed_mv_chain_b AS " +
            "SELECT id, value FROM managed_mv_chain_a"
        )
        .collect()
      spark
        .sql(
          "CREATE MATERIALIZED VIEW managed_mv_chain_c AS " +
            "SELECT id, value FROM managed_mv_chain_b"
        )
        .collect()

      spark.sql("DROP MATERIALIZED VIEW managed_mv_chain_a CASCADE").collect()

      Seq("managed_mv_chain_a", "managed_mv_chain_b", "managed_mv_chain_c").foreach { name =>
        spark.catalog.tableExists(name) shouldBe false
        MvCatalog.lookup(spark, org.apache.spark.sql.catalyst.TableIdentifier(name)) shouldBe None
      }
    }

    it("deduplicates materialized-view fan-out and diamond descendants") {
      createDeltaSource("managed_mv_diamond_source", "id INT, value STRING")
      insertRows("managed_mv_diamond_source", "(1, 'one')")
      spark
        .sql(
          "CREATE MATERIALIZED VIEW managed_mv_diamond_a AS " +
            "SELECT id, value FROM managed_mv_diamond_source"
        )
        .collect()
      spark
        .sql(
          "CREATE MATERIALIZED VIEW managed_mv_diamond_b AS " +
            "SELECT id, value FROM managed_mv_diamond_a"
        )
        .collect()
      spark
        .sql(
          "CREATE MATERIALIZED VIEW managed_mv_diamond_c AS " +
            "SELECT id, value FROM managed_mv_diamond_a"
        )
        .collect()
      spark
        .sql(
          "CREATE MATERIALIZED VIEW managed_mv_diamond_d AS " +
            "SELECT b.id, b.value FROM managed_mv_diamond_b b " +
            "JOIN managed_mv_diamond_c c ON b.id = c.id"
        )
        .collect()

      spark.sql("DROP MATERIALIZED VIEW managed_mv_diamond_a CASCADE").collect()

      Seq(
        "managed_mv_diamond_a",
        "managed_mv_diamond_b",
        "managed_mv_diamond_c",
        "managed_mv_diamond_d"
      ).foreach(name => spark.catalog.tableExists(name) shouldBe false)
    }

    it("records every parent generation when a materialized descendant is shared by a streaming diamond") {
      createDeltaSource("managed_stream_diamond_source", "id INT, value STRING")
      insertRows("managed_stream_diamond_source", "(1, 'one')")
      val root = createStreamingSql(
        """CREATE STREAMING TABLE managed_stream_diamond_root
          |AS SELECT id, value FROM STREAM managed_stream_diamond_source""".stripMargin
      )
      process(root)
      val left = createStreamingSql(
        """CREATE STREAMING TABLE managed_stream_diamond_left
          |AS SELECT id, value FROM STREAM managed_stream_diamond_root""".stripMargin
      )
      process(left)
      val right = createStreamingSql(
        """CREATE STREAMING TABLE managed_stream_diamond_right
          |AS SELECT id, value FROM STREAM managed_stream_diamond_root""".stripMargin
      )
      process(right)
      spark
        .sql(
          "CREATE MATERIALIZED VIEW managed_stream_diamond_shared AS " +
            "SELECT l.id, l.value FROM managed_stream_diamond_left l " +
            "JOIN managed_stream_diamond_right r ON l.id = r.id"
        )
        .collect()
      val sharedMeta = MvCatalog
        .lookup(
          spark,
          org.apache.spark.sql.catalyst.TableIdentifier("managed_stream_diamond_shared")
        )
        .get
      val sharedTarget = StreamingTableManager.resolveMaterializedCascadePlan(spark, sharedMeta).root
      def cascadeTarget(name: String): StreamingTableCascadeTarget = {
        val target = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(name), requireTableIdMarker = true)
        StreamingTableCascadeTarget(
          "streaming",
          target.name,
          target.identity,
          target.dataPath,
          target.deltaTableId,
          target.tableId,
          StreamingTableMetadata.readManifest(spark, target).sourcePaths
        )
      }
      val leftTarget  = cascadeTarget("managed_stream_diamond_left")
      val rightTarget = cascadeTarget("managed_stream_diamond_right")
      val expected = Map(
        leftTarget.identity  -> StreamingDropRecovery.generation(leftTarget),
        rightTarget.identity -> StreamingDropRecovery.generation(rightTarget)
      )

      spark.sql("DROP STREAMING TABLE managed_stream_diamond_root").collect()

      val sharedArchives = archivedManagedTargets(
        Seq("managed_stream_diamond_shared"),
        StreamingDependencyCatalog.materializedIdentity("managed_stream_diamond_shared")
      )
      sharedArchives should have size 1
      val parents = checkpointArchiveEvent(sharedArchives.head).path("parentGenerations")
      parents.isArray shouldBe true
      val entries = (0 until parents.size()).map { index =>
        parents.get(index).path("identity").asText() -> parents.get(index).path("generation").asText()
      }.toMap
      entries shouldBe expected
      StreamingDropRecovery.materializedArchive(spark, sharedTarget, leftTarget).isDefined shouldBe true
      StreamingDropRecovery.materializedArchive(spark, sharedTarget, rightTarget).isDefined shouldBe true
      Seq("managed_stream_diamond_root", "managed_stream_diamond_left", "managed_stream_diamond_right")
        .foreach(name => spark.catalog.tableExists(name) shouldBe false)
    }

    it("refuses a live replacement of a materialized parent before dropping its dependent view") {
      createDeltaSource("managed_mv_replacement_source", "id INT, value STRING")
      insertRows("managed_mv_replacement_source", "(1, 'original')")
      spark
        .sql(
          "CREATE MATERIALIZED VIEW managed_mv_replacement_parent AS " +
            "SELECT id, value FROM managed_mv_replacement_source"
        )
        .collect()
      spark
        .sql(
          "CREATE MATERIALIZED VIEW managed_mv_replacement_child AS " +
            "SELECT id, value FROM managed_mv_replacement_parent"
        )
        .collect()
      val parentId   = org.apache.spark.sql.catalyst.TableIdentifier("managed_mv_replacement_parent")
      val childId    = org.apache.spark.sql.catalyst.TableIdentifier("managed_mv_replacement_child")
      val parentMeta = MvCatalog.lookup(spark, parentId).get
      val childMeta  = MvCatalog.lookup(spark, childId).get
      spark.sessionState.catalog.dropTable(parentId, ignoreIfNotExists = false, purge = false)
      val replacementLocation = new org.apache.hadoop.fs.Path(parentMeta.location + "_replacement").toString
      spark
        .sql(
          s"CREATE TABLE managed_mv_replacement_parent USING DELTA LOCATION '$replacementLocation' AS " +
            "SELECT 99 AS id, 'replacement' AS value"
        )
        .collect()

      val refused = intercept[org.apache.spark.sql.AnalysisException] {
        spark.sql("DROP MATERIALIZED VIEW managed_mv_replacement_parent CASCADE").collect()
      }
      refused.getMessage should include("managed_mv_replacement_child")
      MvCatalog.lookup(spark, parentId) shouldBe None
      MvCatalog.lookup(spark, childId) shouldBe Some(childMeta)
      spark.sql("SELECT * FROM managed_mv_replacement_parent").collect().map(_.getInt(0)).toSeq shouldBe Seq(99)
      spark.sql("SELECT * FROM managed_mv_replacement_child").collect().map(_.getInt(0)).toSeq shouldBe Seq(1)
    }

    it("drops a materialized and streaming mixed chain before rebuilding its streaming root") {
      createDeltaSource("managed_mixed_rebuild_source", "id INT, value STRING")
      insertRows("managed_mixed_rebuild_source", "(1, 'one')")
      val root = createStreamingSql(
        """CREATE STREAMING TABLE managed_mixed_rebuild_a
          |AS SELECT id, value FROM STREAM managed_mixed_rebuild_source""".stripMargin
      )
      process(root)
      spark
        .sql(
          "CREATE MATERIALIZED VIEW managed_mixed_rebuild_b AS " +
            "SELECT id, value FROM managed_mixed_rebuild_a"
        )
        .collect()
      val leaf = createStreamingSql(
        """CREATE STREAMING TABLE managed_mixed_rebuild_c
          |AS SELECT id, value FROM STREAM managed_mixed_rebuild_b""".stripMargin
      )
      process(leaf)
      val materializedName = org.apache.spark.sql.catalyst.TableIdentifier("managed_mixed_rebuild_b")
      val materializedMeta = MvCatalog.lookup(spark, materializedName).get
      MvCatalog.upsert(
        spark,
        materializedMeta.copy(sourceTables = Seq("fabric_internal.managed_mixed_rebuild_a"))
      )
      val oldRoot =
        StreamingTableMetadata.resolveDeltaTarget(spark, Seq("managed_mixed_rebuild_a"), requireTableIdMarker = true)
      val oldLeaf =
        StreamingTableMetadata.resolveDeltaTarget(spark, Seq("managed_mixed_rebuild_c"), requireTableIdMarker = true)

      val rebuilt = createStreamingSql(
        """CREATE STREAMING TABLE managed_mixed_rebuild_a
          |OPTIONS ('onQueryChange' = 'rebuild')
          |AS SELECT id, value FROM STREAM managed_mixed_rebuild_source WHERE id = 1""".stripMargin
      )
      process(rebuilt)

      spark.catalog.tableExists("managed_mixed_rebuild_a") shouldBe true
      spark.catalog.tableExists("managed_mixed_rebuild_b") shouldBe false
      spark.catalog.tableExists("managed_mixed_rebuild_c") shouldBe false
      val rootArchives = archivedCheckpoints(oldRoot)
      val viewArchives = archivedManagedTargets(
        Seq("managed_mixed_rebuild_b"),
        StreamingDependencyCatalog.materializedIdentity("managed_mixed_rebuild_b")
      )
      val leafArchives = archivedCheckpoints(oldLeaf)
      rootArchives should have size 1
      viewArchives should have size 1
      leafArchives should have size 1
      val events = Seq(rootArchives.head, viewArchives.head, leafArchives.head).map(checkpointArchiveEvent)
      events.map(_.get("operationId").asText()).distinct should have size 1
      events.map(_.get("rootTarget").asText()).distinct shouldBe Seq(oldRoot.identity)
      events.map(_.get("action").asText()) should contain theSameElementsAs Seq("rebuild", "cascade", "cascade")
      events
        .find(_.get("target").get("kind").asText() == "materialized")
        .get
        .get("causedBy")
        .asText() shouldBe oldRoot.identity
    }

    it("drops a streaming child before its materialized-view parent") {
      createDeltaSource("managed_mv_stream_source", "id INT, value STRING")
      insertRows("managed_mv_stream_source", "(1, 'one')")
      spark
        .sql(
          "CREATE MATERIALIZED VIEW managed_mv_stream_parent AS " +
            "SELECT id, value FROM managed_mv_stream_source"
        )
        .collect()
      val child = createStreamingSql(
        """CREATE STREAMING TABLE managed_mv_stream_child
          |AS SELECT id, value FROM STREAM managed_mv_stream_parent""".stripMargin
      )
      process(child)

      spark.sql("DROP MATERIALIZED VIEW managed_mv_stream_parent CASCADE").collect()

      spark.catalog.tableExists("managed_mv_stream_parent") shouldBe false
      spark.catalog.tableExists("managed_mv_stream_child") shouldBe false
    }

    it("drops materialized descendants when explicitly dropping a streaming parent") {
      createDeltaSource("managed_stream_drop_source", "id INT, value STRING")
      insertRows("managed_stream_drop_source", "(1, 'one')")
      val parent = createStreamingSql(
        """CREATE STREAMING TABLE managed_stream_drop_parent
          |AS SELECT id, value FROM STREAM managed_stream_drop_source""".stripMargin
      )
      process(parent)
      spark
        .sql(
          "CREATE MATERIALIZED VIEW managed_stream_drop_child AS " +
            "SELECT id, value FROM managed_stream_drop_parent"
        )
        .collect()

      spark.sql("DROP STREAMING TABLE managed_stream_drop_parent").collect()

      spark.catalog.tableExists("managed_stream_drop_parent") shouldBe false
      spark.catalog.tableExists("managed_stream_drop_child") shouldBe false
    }

    it("drops descendants when the streaming parent's durable dependency record is missing") {
      createDeltaSource("managed_legacy_drop_source", "id INT, value STRING")
      insertRows("managed_legacy_drop_source", "(1, 'one')")
      val parent = createStreamingSql(
        """CREATE STREAMING TABLE managed_legacy_drop_parent
          |AS SELECT id, value FROM STREAM managed_legacy_drop_source""".stripMargin
      )
      process(parent)
      spark
        .sql(
          "CREATE MATERIALIZED VIEW managed_legacy_drop_child AS " +
            "SELECT id, value FROM managed_legacy_drop_parent"
        )
        .collect()
      val parentIdentity =
        StreamingTableMetadata.canonicalIdentity(spark, Seq("managed_legacy_drop_parent"))
      StreamingDependencyCatalog.removeTargetRecordForTesting(spark, parentIdentity)

      spark.sql("DROP STREAMING TABLE managed_legacy_drop_parent").collect()

      spark.catalog.tableExists("managed_legacy_drop_parent") shouldBe false
      spark.catalog.tableExists("managed_legacy_drop_child") shouldBe false
    }

    it("fails a materialized-view drop before mutation when a streaming child record is corrupt") {
      createDeltaSource("managed_mv_corrupt_source", "id INT, value STRING")
      insertRows("managed_mv_corrupt_source", "(1, 'one')")
      spark
        .sql(
          "CREATE MATERIALIZED VIEW managed_mv_corrupt_parent AS " +
            "SELECT id, value FROM managed_mv_corrupt_source"
        )
        .collect()
      val child = createStreamingSql(
        """CREATE STREAMING TABLE managed_mv_corrupt_child
          |AS SELECT id, value FROM STREAM managed_mv_corrupt_parent""".stripMargin
      )
      process(child)
      val childIdentity =
        StreamingTableMetadata.canonicalIdentity(spark, Seq("managed_mv_corrupt_child"))
      StreamingDependencyCatalog.removeTargetRecordForTesting(spark, childIdentity)

      an[org.apache.spark.sql.AnalysisException] should be thrownBy {
        spark.sql("DROP MATERIALIZED VIEW managed_mv_corrupt_parent CASCADE").collect()
      }

      spark.catalog.tableExists("managed_mv_corrupt_parent") shouldBe true
      spark.catalog.tableExists("managed_mv_corrupt_child") shouldBe true
      Option(spark.streams.get(child.queryId)).exists(_.isActive) shouldBe true
    }
  }
}
