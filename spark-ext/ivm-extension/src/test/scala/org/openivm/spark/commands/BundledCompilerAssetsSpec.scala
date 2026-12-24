package org.openivm.spark.commands

import java.io.ByteArrayInputStream
import java.nio.file.Files
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class BundledCompilerAssetsSpec extends AnyFunSuite with Matchers {
  private val binaries = Map("duckdb" -> "cli", "openivm.duckdb_extension" -> "extension")

  private def extract(assets: Map[String, String])(check: ((String, String)) => Unit): Unit = {
    val dir = Files.createTempDirectory("bundled-compiler-test").toFile
    try {
      val result = OpenIvmCompilers.extractBundledAssets(
        dir,
        name =>
          assets
            .get(name.stripPrefix("/openivm-native/"))
            .map(text => new ByteArrayInputStream(text.getBytes("UTF-8")))
            .orNull
      )
      check(result)
    } finally {
      Option(dir.listFiles()).toSeq.flatten.foreach(_.delete())
      dir.delete()
    }
  }

  test("extract the shipped C++ runtime beside the executable") {
    extract(binaries + ("libstdc++.so.6" -> "cxx")) { case (_, cli) =>
      new java.io.File(cli).canExecute shouldBe true
      val runtime = java.nio.file.Paths.get(new java.io.File(cli).getParent, "libstdc++.so.6")
      new String(Files.readAllBytes(runtime), "UTF-8") shouldBe "cxx"
    }
  }

  test("older bundles without the runtime keep the host's libstdc++") {
    extract(binaries) { case (_, cli) =>
      new java.io.File(new java.io.File(cli).getParentFile, "libstdc++.so.6").exists shouldBe false
    }
  }

  test("a library-path override is searched before the shipped runtime, not instead of it") {
    OpenIvmCompilers.nativeLibraryPath(None, "/tmp/assets/duckdb") shouldBe Some("/tmp/assets")
    OpenIvmCompilers.nativeLibraryPath(Some("/opt/cxx"), "/tmp/assets/duckdb") shouldBe
      Some(s"/opt/cxx${java.io.File.pathSeparator}/tmp/assets")
  }
}
