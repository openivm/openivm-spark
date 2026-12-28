package org.openivm.spark.commands

import org.openivm.spark.common.{DeltaTableVersion, MvCatalog, MvMetadata}
import org.openivm.spark.common.rocksdb.StateSyncLostPublicationSpec
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode}
import org.openivm.spark.streaming.StreamingTableMetadata

abstract class RestoredSwapScenarios extends StateSyncLostPublicationSpec("restored-swap") {
  self: IvmParityMode =>

  // A cold restart is a new driver process, which has no memory of this one's failed CREATE publications.
  override protected def coldStart(): Unit = {
    super.coldStart()
    val field = CreatePublicationMutex.getClass.getDeclaredFields.find(_.getName.endsWith("locks")).get
    field.setAccessible(true)
    field.get(CreatePublicationMutex).asInstanceOf[java.util.Map[_, _]].clear()
  }

  Seq("swap", "pair").foreach { trigger =>
    it(
      s"refuses both refresh forms after a lost $trigger, then loads a fresh generation without touching its predecessor"
    ) {
      val prefix = s"rsw_${modeLabel}_$trigger"
      val source = s"default.${prefix}_src"
      val view   = s"default.${prefix}_view"
      val name   = spark.sessionState.sqlParser.parseTableIdentifier(view)
      def stored = MvCatalog.lookupStored(spark, name)
      def statement(query: String, hash: String) =
        s"MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') AS $query"
      val all         = s"SELECT id, v FROM $source"
      val next        = s"$all WHERE v > 0"
      val hash        = "b" * 32
      val replacement = statement(next, hash)
      val guarded     = s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS"
      sql(s"CREATE TABLE $source (id INT, v INT) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1,10),(1,10),(2,-3)")
      sql(s"CREATE ${statement(all, "a" * 32)}").collect()
      val old = stored.get
      if (trigger == "swap")
        intercept[SimulatedReplaceCrash] {
          CommandConcurrencyInjection.withAfterReplaceRegistration(throw new SimulatedReplaceCrash) {
            sql(s"CREATE OR REPLACE $replacement").collect()
          }
        }
      else {
        // Only a driver without the name-reuse fence publishes a CREATE over a lost DROP.
        losePublication(sql(s"DROP MATERIALIZED VIEW $view").collect())
        losePublication(CommandConcurrencyInjection.withoutNameReuseFence(sql(s"CREATE $replacement").collect()))
      }
      val path = spark.sessionState.catalog.getTableMetadata(name).location.toString
      def generation(location: String): (String, Long) = {
        val target = DeltaTableVersion.requireSnapshot(spark, location)
        target.metadata.id -> target.version
      }
      val deployed = generation(path)
      val oldId    = old.properties(MvMetadata.TargetDeltaTableIdKey)
      deployed._1 should not be oldId
      val before = s"$next AND id < 3"
      coldStart()
      stored shouldBe Some(old)
      sql(s"INSERT INTO $source VALUES (3,50),(4,-40)")
      intercept[IllegalStateException](sql(guarded).collect()).getMessage should include(
        if (trigger == "swap") "not the registered live target" else "query hash mismatch"
      )
      intercept[IllegalStateException](refreshMv(view)).getMessage should include("nothing was modified")
      generation(path) shouldBe deployed
      stored shouldBe Some(old)
      assertMvCorrect(view, before)
      val clause = if (trigger == "swap") "" else "IF EXISTS "
      sql(s"DROP MATERIALIZED VIEW $clause$view").collect()
      coldStart()
      stored shouldBe empty
      generation(path) shouldBe deployed
      assertMvCorrect(view, before)
      val archived = StreamingTableMetadata.normalizePath(spark, path)
      val index    = StreamingTableMetadata.resetIndexPath(spark, archived)
      val entry    = new org.apache.hadoop.fs.Path(index.getParent, s"mv-orphan-v1-${index.getName}")
      val input    = entry.getFileSystem(spark.sessionState.newHadoopConf()).open(entry)
      val record =
        try scala.io.Source.fromInputStream(input, "UTF-8").mkString
        finally input.close()
      record should include(deployed._1)
      record should include(archived)
      sql(s"CREATE $replacement").collect()
      val current = stored.get
      Set(oldId, deployed._1) should not contain current.properties(MvMetadata.TargetDeltaTableIdKey)
      coldStart()
      stored shouldBe Some(current)
      assertMvCorrect(view, next)
      sql(s"INSERT INTO $source VALUES (5,80),(5,80)")
      sql(guarded).collect()
      assertMvCorrect(view, next)
      generation(path) shouldBe deployed
      spark.read.format("delta").load(path).createOrReplaceTempView(s"${prefix}_retained")
      assertMvCorrect(s"${prefix}_retained", before)
      if (trigger == "swap") generation(old.location) shouldBe ((oldId, old.lastVersion))
    }
  }
}

class RestoredSwapCdfSpec       extends RestoredSwapScenarios with CdfMode
class RestoredSwapInterceptSpec extends RestoredSwapScenarios with InterceptMode
