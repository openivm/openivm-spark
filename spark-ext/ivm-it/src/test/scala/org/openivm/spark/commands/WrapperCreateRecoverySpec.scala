package org.openivm.spark.commands

import java.io.IOException
import java.nio.file.{Files, Path, Paths}

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaTableVersion, LakehouseRoots, MvCatalog, SessionCatalogLookup}
import org.openivm.spark.common.rocksdb.{OpenIvmStateSync, StateSyncWriterLeaseSpec}

private[commands] object WrapperCreateStop {
  val name   = TableIdentifier("wcr_agg", Some("default"))
  val view   = "default.wcr_agg"
  val source = "default.wcr_src"
  val query  = s"SELECT k, count(*) AS copies, sum(v) AS total FROM $source GROUP BY k"
  val ddl    = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS $query"

  def setup(spark: SparkSession): Unit = {
    spark.sql(s"CREATE TABLE $source (k INT, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    spark.sql(s"INSERT INTO $source VALUES (1, 2)")
    OpenIvmStateSync.backupNow(spark)
  }

  def interrupt(spark: SparkSession)(fault: => Unit): Unit =
    CommandConcurrencyInjection.afterPublicViewDdl.withValue(Some(() => fault))(spark.sql(ddl).collect())

  def main(args: Array[String]): Unit = {
    val first = args(1) == "load"
    val spark = ColdCreateProof.start(Paths.get(args(0)), if (first) 0 else 1)
    if (first) {
      setup(spark)
      CreateRecoveryProof.withPublicationHook { (path, promoted) =>
        if (!promoted && path.getName == "_openivm-backed-create-v1") Runtime.getRuntime.halt(73)
      }(spark.sql(ddl).collect())
    } else interrupt(spark)(Runtime.getRuntime.halt(73))
  }
}

class WrapperCreateRecoverySpec extends ColdCreateProofFixture {
  import WrapperCreateStop._

  private def recover(spark: SparkSession): Unit = {
    val desc   = SessionCatalogLookup.getTableMetadata(spark, name)
    val path   = MvCommandHelper.mvLocation(spark, MvCommandHelper.dataTableId(name))
    val before = DeltaTableVersion.requireSnapshot(spark, path)
    MvCatalog.lookupStored(spark, name) shouldBe empty
    spark.sql(s"INSERT INTO $source VALUES (1, 5), (2, 9)")
    spark.sql(ddl).collect()
    MvCatalog.lookupStored(spark, name) should not be empty
    SessionCatalogLookup.getTableMetadata(spark, name) shouldBe desc
    val after = DeltaTableVersion.requireSnapshot(spark, path)
    (after.metadata.id, after.version) shouldBe ((before.metadata.id, before.version))
    sameBag(spark.table(view), spark.sql("SELECT 1 AS k, 1L AS copies, 2L AS total"))
    spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
    sameBag(spark.table(view), spark.sql(query))
  }

  it("publishes the original wrapper and load after a cold stop between view DDL and registration") {
    val directory = root("wrapper-kill")
    Seq("load", "wrapper").foreach { cut =>
      stopDriver(directory, "org.openivm.spark.commands.WrapperCreateStop", cut)
      StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    }
    session(directory, 2)(recover)
  }

  private def failedDdl(spark: SparkSession, directory: Path): Unit = {
    spark.conf.set(LakehouseRoots.ManagedTablesRootKey, directory.resolve("my lake").resolve("Tables").toString)
    setup(spark)
    val error = intercept[IOException](interrupt(spark)(throw new IOException("catalog response unavailable")))
    error.getMessage shouldBe "catalog response unavailable"
    SessionCatalogLookup.getTableMetadata(spark, name).properties should not contain key(CreateRecoveryProof.Generation)
  }

  it("retries a committed view DDL with a lost response in the same session without a wrapper token") {
    val directory = root("wrapper-response")
    session(directory) { spark =>
      failedDdl(spark, directory)
      recover(spark)
    }
  }

  it("keeps the same Delta backing reached by another path after a lost view DDL response") {
    val directory = root("wrapper-alias")
    session(directory) { spark =>
      setup(spark)
      val backing = MvCommandHelper.dataTableId(name)
      val path    = MvCommandHelper.mvLocation(spark, backing)
      val catalog = spark.sessionState.catalog
      val alias   = directory.resolve("backing-alias")
      val lost    = new IOException("view DDL response lost")
      var saved   = Option.empty[org.apache.spark.sql.catalyst.catalog.CatalogTable]
      intercept[IOException] {
        interrupt(spark) {
          val desc = SessionCatalogLookup.getTableMetadata(spark, name)
          saved = Some(desc)
          val target = Paths.get(new org.apache.hadoop.fs.Path(path).toUri.getPath)
          Files.createSymbolicLink(alias, target)
          val from = " FROM " + MvCommandHelper.sqlIdent(backing)
          val text = desc.viewText.get.replace(from, s" FROM delta.`$alias`")
          text should not be desc.viewText.get
          catalog.alterTable(desc.copy(viewText = Some(text)))
          catalog.refreshTable(name)
          val read = DeltaTableVersion.analyzedDeltaLogOption(spark, view).get
          read.dataPath.toUri.getPath shouldBe alias.toString
          read.update().metadata.id shouldBe DeltaTableVersion.requireSnapshot(spark, path).metadata.id
          throw lost
        }
      } shouldBe lost
      sameBag(spark.table(view), spark.sql("SELECT 1 AS k, 1L AS copies, 2L AS total"))
      // The next catalog read returns its canonical spelling again; neither relation is recreated.
      catalog.alterTable(saved.get)
      catalog.refreshTable(name)
      recover(spark)
    }
  }

  it("keeps a different public view and never registers it against the proved backing") {
    val directory = root("wrapper-foreign")
    session(directory) { spark =>
      spark.conf.set(LakehouseRoots.ManagedTablesRootKey, directory.resolve("my lake").resolve("Tables").toString)
      setup(spark)
      val path       = MvCommandHelper.mvLocation(spark, MvCommandHelper.dataTableId(name))
      var originalId = Option.empty[String]
      intercept[AnalysisException] {
        interrupt(spark) {
          originalId = Some(DeltaTableVersion.requireSnapshot(spark, path).metadata.id)
          spark
            .newSession()
            .sql(s"ALTER VIEW $view AS SELECT k, count(*) AS copies, sum(v + 1) AS total FROM $source GROUP BY k")
        }
      }.getMessage should include("TABLE_OR_VIEW_ALREADY_EXISTS")
      val foreign = SessionCatalogLookup.getTableMetadata(spark, name)
      intercept[AnalysisException](spark.sql(ddl).collect()).getMessage should include("TABLE_OR_VIEW_ALREADY_EXISTS")
      SessionCatalogLookup.getTableMetadata(spark, name) shouldBe foreign
      originalId shouldBe Some(DeltaTableVersion.requireSnapshot(spark, path).metadata.id)
      MvCatalog.lookupStored(spark, name) shouldBe empty
      sameBag(spark.table(view), spark.sql("SELECT 1 AS k, 1L AS copies, 3L AS total"))
    }
  }
}
