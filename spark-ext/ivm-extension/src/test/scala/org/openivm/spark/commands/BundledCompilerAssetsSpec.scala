package org.openivm.spark.commands

import java.io.ByteArrayInputStream
import java.nio.file.Files
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class BundledCompilerAssetsSpec extends AnyFunSuite with Matchers {
  private val binaries = Map("duckdb" -> "cli", "openivm.duckdb_extension" -> "extension")
  private val runtime  = Seq("libstdc++.so.6", "libgcc_s.so.1")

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
    extract(binaries ++ runtime.map(name => name -> name)) { case (_, cli) =>
      new java.io.File(cli).canExecute shouldBe true
      runtime.foreach { name =>
        val library = java.nio.file.Paths.get(new java.io.File(cli).getParent, name)
        new String(Files.readAllBytes(library), "UTF-8") shouldBe name
      }
    }
  }

  test("older bundles without the runtime keep the host's") {
    extract(binaries) { case (_, cli) =>
      runtime.foreach(name => new java.io.File(new java.io.File(cli).getParentFile, name).exists shouldBe false)
    }
  }

  test("a library-path override is searched before the shipped runtime, not instead of it") {
    OpenIvmCompilers.nativeLibraryPath(None, "/tmp/assets/duckdb") shouldBe Some("/tmp/assets")
    OpenIvmCompilers.nativeLibraryPath(Some("/opt/cxx"), "/tmp/assets/duckdb") shouldBe
      Some(s"/opt/cxx${java.io.File.pathSeparator}/tmp/assets")
  }
}
