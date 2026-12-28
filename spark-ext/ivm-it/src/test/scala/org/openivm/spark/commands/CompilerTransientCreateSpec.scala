package org.openivm.spark.commands

import org.apache.spark.SparkContext
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{MvCatalog, MvMetadata}
import org.openivm.spark.compiler.{OpenIvmCompiler, OpenIvmCompilerTransientException}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.nio.file.{Files, Paths}

class CompilerTransientCreateSpec extends IvmParitySpecBase("compiler-transient-create") with CdfMode {
  it("leaves AUTO and STRICT unregistered after helper failure and admits the same statements on retry") {
    sql("CREATE TABLE ctc_source (id INT) USING DELTA")
    sql("INSERT INTO ctc_source VALUES (1), (2)")
    val query          = "SELECT id FROM ctc_source"
    val real           = OpenIvmCompilers.forSession(spark)
    val cli            = Paths.get(warehouseDir, "test-duckdb")
    def enable(): Unit = Files.createSymbolicLink(cli, Paths.get(real.cliPath).toAbsolutePath)
    enable()
    val runtime = OpenIvmCompiler.build(real.extensionPath, cli.toString)

    // Use a private CLI link for this SparkContext, never change the shared devcontainer executable.
    val key   = "spark.openivm.compiler.cliLibraryPath"
    val field = OpenIvmCompilers.getClass.getDeclaredFields.find(_.getName.endsWith("runtimes")).get
    field.setAccessible(true)
    val cache =
      field.get(OpenIvmCompilers).asInstanceOf[java.util.Map[SparkContext, Map[Option[String], OpenIvmCompiler]]]
    val context = spark.sparkContext
    val saved   = cache.get(context)
    cache.put(context, saved.updated(Some(warehouseDir), runtime))
    spark.conf.set(key, warehouseDir)
    try {
      sql(s"CREATE MATERIALIZED VIEW ctc_control AS $query")
      for ((view, policy) <- Seq("ctc_auto" -> "AUTO", "ctc_strict" -> "INCREMENTAL STRICT")) {
        val ddl = s"CREATE MATERIALIZED VIEW $view REFRESH POLICY $policy AS $query"
        Files.delete(cli)
        val failure =
          try intercept[OpenIvmCompilerTransientException](sql(ddl))
          finally enable()
        failure.retryable shouldBe true
        failure.condition shouldBe "OPENIVM_COMPILER_TRANSIENT"
        failure.getMessage should include("I/O helper failed (exit 4)")
        spark.catalog.tableExists(view) shouldBe false
        def meta = MvCatalog.lookup(spark, TableIdentifier(view))
        meta shouldBe None
        sql(ddl)
        meta.get.properties(MvMetadata.CompileRefreshTypeKey) shouldBe "SIMPLE_PROJECTION"
        assertMvCorrect(view, query)
      }
    } finally {
      spark.conf.unset(key)
      cache.put(context, saved)
      runtime.close()
      Files.deleteIfExists(cli)
    }
  }
}
