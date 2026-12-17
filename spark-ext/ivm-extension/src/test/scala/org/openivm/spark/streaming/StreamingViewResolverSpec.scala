package org.openivm.spark.streaming

import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.scalatest.funspec.AnyFunSpec

import java.nio.file.Files

class StreamingViewResolverSpec extends AnyFunSpec with StreamingTableTestFixture {

  describe("STREAM boundary table detection") {
    it("scopes local text file listing to the source session and respects user settings") {
      val inbox   = Files.createTempDirectory("stream-resolver-")
      val key     = "spark.sql.sources.parallelPartitionDiscovery.parallelism"
      val session = spark.newSession()
      def listing = {
        val text = UnresolvedRelation(Seq("text", inbox.toUri.toString), isStreaming = true)
        val leaf = StreamingViewResolver.expand(session, text).collectLeaves().head
        StreamingPlanCompatibility.extract(leaf).collect { case source: CompatibleV1StreamingRelation =>
          source.dataSource.sparkSession.sessionState.conf.parallelPartitionDiscoveryParallelism
        }
      }
      try {
        session.conf.unset(key)
        val original = session.conf.get(key)
        listing shouldBe Some(session.sparkContext.defaultParallelism)
        session.conf.get(key) shouldBe original
        session.conf.set(key, "73")
        listing shouldBe Some(73)
      } finally Files.delete(inbox)
    }

    it("recognizes catalog tables so their boundaries skip analysis") {
      val source = "svr_table_source"
      createSource(source)
      val database = spark.catalog.currentDatabase

      StreamingViewResolver.isSessionCatalogTable(spark, Seq(source)) shouldBe true
      StreamingViewResolver.isSessionCatalogTable(spark, Seq(database, source)) shouldBe true
      StreamingViewResolver.isSessionCatalogTable(spark, Seq("spark_catalog", database, source)) shouldBe true
    }

    it("leaves views, temporary views and unknown names to full resolution") {
      val source = "svr_view_source"
      createSource(source)
      spark.sql(s"CREATE OR REPLACE VIEW svr_view AS SELECT * FROM $source").collect()
      spark.sql(s"CREATE OR REPLACE TEMPORARY VIEW svr_temp_view AS SELECT * FROM $source").collect()

      StreamingViewResolver.isSessionCatalogTable(spark, Seq("svr_view")) shouldBe false
      StreamingViewResolver.isSessionCatalogTable(spark, Seq("svr_temp_view")) shouldBe false
      StreamingViewResolver.isSessionCatalogTable(spark, Seq("svr_missing_table")) shouldBe false
      StreamingViewResolver.isSessionCatalogTable(spark, Seq("other_catalog", "default", source)) shouldBe false
    }
  }
}
