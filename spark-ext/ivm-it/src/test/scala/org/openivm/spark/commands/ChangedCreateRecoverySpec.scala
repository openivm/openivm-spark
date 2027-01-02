package org.openivm.spark.commands

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.security.MessageDigest

import org.apache.hadoop.fs.{Path => HadoopPath}
import org.openivm.spark.common.{DeltaTableVersion, LakehouseRoots, MvCatalog, SessionCatalogLookup}
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec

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
          }
        }
      }
      val failures = attempts.collect { case (route, scala.util.Failure(error)) => s"$route: ${error.toString}" }
      withClue(failures.mkString("\n")) { failures shouldBe empty }
    }
  }
}
