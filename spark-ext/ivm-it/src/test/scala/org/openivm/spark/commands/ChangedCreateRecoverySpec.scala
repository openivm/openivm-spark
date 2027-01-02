package org.openivm.spark.commands

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.security.MessageDigest

import org.apache.hadoop.fs.{Path => HadoopPath}
import org.openivm.spark.common.{DeltaTableVersion, LakehouseRoots, MvCatalog, SessionCatalogLookup}
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec

private[commands] object ChangedCreateRecoveryStop {
  def declaration(root: java.nio.file.Path): (String, String) = {
    val query = ColdCreateProof.query(root).replace("WHERE ok", "WHERE v >= 8")
    val hash  = MessageDigest.getInstance("MD5").digest(query.getBytes(UTF_8)).map(b => f"${b & 255}%02x").mkString
    val ddl = ColdCreateProof
      .declaration(root)
      .replace(ColdCreateProof.query(root), query)
      .replace("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", hash)
    query -> ddl
  }

  def main(args: Array[String]): Unit = {
    val root  = java.nio.file.Paths.get(args(0))
    val spark = ColdCreateProof.start(root, 1)
    CreateRecoveryProof.withPublicationHook { (path, promoted) =>
      if (promoted && path.getName == "_openivm-direct-create-v1")
        Runtime.getRuntime.halt(73)
    }(spark.sql(declaration(root)._2).collect())
    throw new IllegalStateException("Changed CREATE did not reach its second post-commit crash")
  }
}

class ChangedCreateRecoverySpec extends ColdCreateProofFixture {
  private val routes = Seq("normal", "drop-mv", "drop-physical", "explicit-create")

  Seq("plain", "schema", "append", "backing", "wrapper").foreach { cut =>
    it(s"rebuilds a changed first CREATE through all four SQL routes after the $cut cut") {
      val attempts = routes.map { route =>
        route -> scala.util.Try {
          val directory = root(s"changed-$cut-$route")
          cut match {
            case "plain" =>
              stopDriver(directory, "org.openivm.spark.commands.ColdCreateProof", "after", "false")
            case "schema" | "append" =>
              stopDriver(directory, "org.openivm.spark.commands.PendingCreateReceiptStop", cut)
            case "backing" | "wrapper" =>
              stopDriver(directory, "org.openivm.spark.commands.WrapperCreateStop", "load")
              if (cut == "wrapper") {
                StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
                stopDriver(directory, "org.openivm.spark.commands.WrapperCreateStop", "wrapper")
              }
          }
          StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
          session(directory, if (cut == "wrapper") 2 else 1) { spark =>
            val grouped = cut == "backing" || cut == "wrapper"
            val pending = cut == "schema" || cut == "append"
            if (pending)
              FabricLakehouseCatalog.alias(spark, "dbo", Files.readString(directory.resolve("database")))
            val view =
              if (grouped) WrapperCreateStop.view
              else if (pending) PendingCreateReceiptStop.view
              else ColdCreateProof.view
            val name = spark.sessionState.sqlParser.parseTableIdentifier(view)
            val data = if (grouped) MvCommandHelper.dataTableId(name) else name
            val path = MvCommandHelper.mvLocation(spark, data)
            val old  = DeltaTableVersion.requireSnapshot(spark, path)
            val fs   = old.deltaLog.dataPath.getFileSystem(spark.sessionState.newHadoopConf())
            val log  = new HadoopPath(old.deltaLog.dataPath, "_delta_log")
            val files = fs
              .listStatus(log)
              .filter(_.isFile)
              .map { status =>
                val in = fs.open(status.getPath)
                try status.getPath.getName -> in.readAllBytes().toVector
                finally in.close()
              }
              .toMap
            if (!SessionCatalogLookup.tableExists(spark, data))
              spark.sql(s"CREATE TABLE ${MvCommandHelper.sqlIdent(data)} USING DELTA LOCATION '$path'").collect()
            val query =
              if (grouped) WrapperCreateStop.query.replace("GROUP BY", "WHERE v >= 5 GROUP BY")
              else if (pending) PendingCreateReceiptStop.body(directory) + " WHERE id >= 8"
              else ColdCreateProof.query(directory).replace("WHERE ok", "WHERE v >= 8")
            val hash =
              MessageDigest.getInstance("MD5").digest(query.getBytes(UTF_8)).map(b => f"${b & 255}%02x").mkString
            val original =
              if (grouped) WrapperCreateStop.ddl.replace(WrapperCreateStop.query, query)
              else if (pending)
                PendingCreateReceiptStop.ddl(directory).replace(PendingCreateReceiptStop.body(directory), query)
              else ColdCreateProof.declaration(directory).replace(ColdCreateProof.query(directory), query)
            val declaration =
              if (pending)
                original.replace(
                  "TBLPROPERTIES (",
                  s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash',"
                )
              else if (grouped)
                original.replace(
                  " REFRESH POLICY",
                  s" TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY"
                )
              else original.replace("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", hash)
            val eligibility = spark.sql(s"SHOW OPENIVM REFRESH ELIGIBILITY $view EXPECT QUERY HASH '$hash'").collect()
            eligibility.mkString should include("registration_missing")
            route match {
              case "drop-mv" => spark.sql(s"DROP MATERIALIZED VIEW IF EXISTS $view").collect()
              case "drop-physical" =>
                if (grouped && SessionCatalogLookup.tableExists(spark, name))
                  spark.sql(s"DROP VIEW $view").collect()
                if (SessionCatalogLookup.tableExists(spark, data))
                  spark.sql(s"DROP TABLE ${MvCommandHelper.sqlIdent(data)}").collect()
              case _ =>
            }
            spark
              .sql(
                if (route == "explicit-create") declaration.replace(" IF NOT EXISTS", "") else declaration
              )
              .collect()
            val current = DeltaTableVersion.requireSnapshot(spark, path)
            current.metadata.id should not be old.metadata.id
            val retained = new HadoopPath(LakehouseRoots.workRoot(spark), s"_ivm/create-residue/${old.metadata.id}")
            val saved    = DeltaTableVersion.requireSnapshot(spark, retained.toString)
            (saved.metadata.id, saved.version) shouldBe ((old.metadata.id, old.version))
            files.foreach { case (file, bytes) =>
              val in = fs.open(new HadoopPath(retained, s"_delta_log/$file"))
              try in.readAllBytes().toVector shouldBe bytes
              finally in.close()
            }
            MvCatalog.lookupStored(spark, name).get.properties(MaterializedViewLifecycle.QueryHashKey) shouldBe hash
            sameBag(spark.table(view), spark.sql(query))
            val reader = view + "_strict_reader"
            spark
              .sql(s"CREATE MATERIALIZED VIEW $reader REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $view")
              .collect()
            sameBag(spark.table(reader), spark.sql(query))
            val source = if (grouped) WrapperCreateStop.source else ColdCreateProof.source(directory)
            spark
              .sql(
                if (grouped) s"INSERT INTO $source VALUES (1, 8), (2, 9)"
                else if (pending) s"INSERT INTO $source VALUES (8), (9), (7)"
                else s"INSERT INTO $source VALUES (9, true), (7, true)"
              )
              .collect()
            spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
            sameBag(spark.table(view), spark.sql(query))
            spark.sql(s"REFRESH MATERIALIZED VIEW $reader").collect()
            sameBag(spark.table(reader), spark.sql(query))
            val version = DeltaTableVersion.requireSnapshot(spark, path).version
            spark.sql(declaration).collect()
            DeltaTableVersion.requireSnapshot(spark, path).version shouldBe version
          }
        }
      }
      val failures = attempts.collect { case (route, scala.util.Failure(error)) => s"$route: ${error.toString}" }
      withClue(failures.mkString("\n")) { failures shouldBe empty }
    }
  }

  private def interruptedPlain(label: String): java.nio.file.Path = {
    val directory = root(label)
    stopDriver(directory, "org.openivm.spark.commands.ColdCreateProof", "after", "false")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    directory
  }

  it("continues the new generation after a second hard kill during changed-SQL recovery") {
    val directory = interruptedPlain("second-kill")
    stopDriver(directory, "org.openivm.spark.commands.ChangedCreateRecoveryStop")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 2) { spark =>
      val view         = ColdCreateProof.view
      val name         = spark.sessionState.sqlParser.parseTableIdentifier(view)
      val path         = MvCommandHelper.mvLocation(spark, name)
      val before       = DeltaTableVersion.requireSnapshot(spark, path)
      val (query, ddl) = ChangedCreateRecoveryStop.declaration(directory)
      spark.sql(ddl).collect()
      val after = DeltaTableVersion.requireSnapshot(spark, path)
      (after.metadata.id, after.version) shouldBe ((before.metadata.id, before.version))
      sameBag(spark.table(view), spark.sql(query))
      spark.sql(s"INSERT INTO ${ColdCreateProof.source(directory)} VALUES (9, true), (7, false)").collect()
      spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
      sameBag(spark.table(view), spark.sql(query))
    }
  }

  it("keeps the original data and foreign registration when another relation claims the generation") {
    val directory = interruptedPlain("foreign-claim")
    session(directory, 1) { spark =>
      val view     = ColdCreateProof.view
      val name     = spark.sessionState.sqlParser.parseTableIdentifier(view)
      val path     = MvCommandHelper.mvLocation(spark, name)
      val before   = DeltaTableVersion.requireSnapshot(spark, path)
      val (_, ddl) = ChangedCreateRecoveryStop.declaration(directory)
      spark.sql(s"CREATE TABLE ccr_foreign_claim USING DELTA LOCATION '$path'").collect()
      intercept[IllegalArgumentException](spark.sql(ddl).collect()).getMessage should include("location is claimed")
      val refused = DeltaTableVersion.requireSnapshot(spark, path)
      (refused.metadata.id, refused.version) shouldBe ((before.metadata.id, before.version))
      sameBag(spark.table("ccr_foreign_claim"), spark.sql("SELECT 7 AS v UNION ALL SELECT 7"))
    }
  }

  it("keeps declaration-bound recovery when the independent ownership receipt is missing") {
    val directory = interruptedPlain("missing-owner")
    session(directory, 1) { spark =>
      val view   = ColdCreateProof.view
      val name   = spark.sessionState.sqlParser.parseTableIdentifier(view)
      val path   = MvCommandHelper.mvLocation(spark, name)
      val before = DeltaTableVersion.requireSnapshot(spark, path)
      val identity = org.openivm.spark.common.RewriteLineage
        .sha256Utf8(org.openivm.spark.streaming.StreamingTableMetadata.normalizePath(spark, path))
      val token = before.metadata.configuration(CreateCommitReceipt.TokenKey)
      val owner = new HadoopPath(LakehouseRoots.workRoot(spark), s"_ivm/create-ownership/$identity/$token")
      owner.getFileSystem(spark.sessionState.newHadoopConf()).delete(owner, true) shouldBe true
      intercept[org.openivm.spark.common.OpenIvmCreateNotAdoptedException](
        spark.sql(ChangedCreateRecoveryStop.declaration(directory)._2).collect()
      )
      DeltaTableVersion.requireSnapshot(spark, path).metadata.id shouldBe before.metadata.id
      spark.sql(ColdCreateProof.declaration(directory)).collect()
      val after = DeltaTableVersion.requireSnapshot(spark, path)
      (after.metadata.id, after.version) shouldBe ((before.metadata.id, before.version))
      sameBag(spark.table(view), spark.sql(ColdCreateProof.query(directory)))
    }
  }
}
