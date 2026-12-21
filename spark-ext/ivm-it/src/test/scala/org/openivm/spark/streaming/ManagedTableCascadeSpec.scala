package org.openivm.spark.streaming

import org.openivm.spark.common.{MvCatalog, StreamingDependencyCatalog}
import org.scalatest.funspec.AnyFunSpec

class ManagedTableCascadeSpec extends AnyFunSpec with StreamingSqlTestSupport {

  describe("managed streaming and materialized table cascades") {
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

      spark.sql("DROP MATERIALIZED VIEW managed_mv_chain_a").collect()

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

      spark.sql("DROP MATERIALIZED VIEW managed_mv_diamond_a").collect()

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

      intercept[org.apache.spark.sql.AnalysisException] {
        spark.sql("DROP MATERIALIZED VIEW managed_mv_replacement_parent").collect()
      }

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

      spark.sql("DROP MATERIALIZED VIEW managed_mv_stream_parent").collect()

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
        spark.sql("DROP MATERIALIZED VIEW managed_mv_corrupt_parent").collect()
      }

      spark.catalog.tableExists("managed_mv_corrupt_parent") shouldBe true
      spark.catalog.tableExists("managed_mv_corrupt_child") shouldBe true
      Option(spark.streams.get(child.queryId)).exists(_.isActive) shouldBe true
    }
  }
}
