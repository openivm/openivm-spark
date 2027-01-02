// build.sbt — root project aggregates 6 sub-modules.
//
// Module dependency graph:
//   ivm-it -> ivm-extension -> ivm-compiler -> ivm-common -> ivm-executor
//   ivm-autoscaler stands alone
//
// Cross-module test inheritance via `compile->compile;test->test`.
//
// All Spark / Delta / Hive deps are `% provided` so the assembled jar is
// runtime-pluggable into a spark-shell (`--jars ivmExtension-<version>-assembly.jar
// --conf spark.sql.extensions=org.openivm.spark.OpenIvmSparkExtensions`). Maven
// publishes target-specific Maven coordinates selected by OPENIVM_SPARK_TARGET.

import Dependencies._
import Settings._

lazy val testInventory = taskKey[File]("Write the sorted discovered test inventory for the selected runtime target")

val openIvmExtensionPath =
  sys.env.getOrElse("OPENIVM_EXTENSION_PATH", "/opt/openivm/openivm.duckdb_extension")
val openIvmCliPath = sys.env.getOrElse("OPENIVM_CLI_PATH", "/opt/openivm/duckdb")
val runtimeTarget  = RuntimeTarget.current

ThisBuild / scalaVersion := runtimeTarget.scalaVersion
ThisBuild / version      := sys.env.getOrElse("PACKAGE_VERSION", "0.1.0-SNAPSHOT")
ThisBuild / organization := "org.openivm"

ThisBuild / javacOptions ++= Seq("--release", "11")
ThisBuild / Test / fork := true
ThisBuild / Test / javaOptions ++= jvmModuleOpts
ThisBuild / Test / parallelExecution := false
ThisBuild / Test / testOptions += Tests.Argument(TestFrameworks.ScalaTest, "-oDF")

// Cap parallel forked JVMs. Override with `-Dopenivm.test.forks=N`.
Global / concurrentRestrictions := Seq(
  Tags.exclusiveGroup(freshDriverTag),
  Tags.limit(Tags.ForkedTestGroup, sys.props.getOrElse("openivm.test.forks", "32").toInt)
)

lazy val root = (project in file("."))
  .aggregate(ivmExecutor, ivmCommon, ivmCompiler, ivmExtension, ivmAutoscaler, ivmIt)
  .settings(
    name           := "openivm-spark",
    publish / skip := true,
    testInventory := {
      val tests = Seq(
        (ivmExecutor / Test / definedTests).value,
        (ivmCommon / Test / definedTests).value,
        (ivmCompiler / Test / definedTests).value,
        (ivmExtension / Test / definedTests).value,
        (ivmAutoscaler / Test / definedTests).value,
        (ivmIt / Test / definedTests).value
      ).flatten.map(_.name).distinct.sorted
      val output = target.value / "test-inventory" / s"${runtimeTarget.id}.txt"
      IO.writeLines(output, tests)
      streams.value.log.info(s"Wrote ${tests.size} tests to $output")
      output
    }
  )

lazy val ivmExecutor = (project in file("ivm-executor"))
  .settings(commonSettings: _*)
  .settings(libraryDependencies ++= Dependencies.executor)

lazy val ivmCommon = (project in file("ivm-common"))
  .dependsOn(ivmExecutor % "compile->compile;test->test")
  .settings(commonSettings: _*)
  .settings(libraryDependencies ++= Dependencies.common)

lazy val ivmCompiler = (project in file("ivm-compiler"))
  .dependsOn(ivmCommon % "compile->compile;test->test")
  .settings(commonSettings: _*)
  .settings(libraryDependencies ++= Dependencies.compiler)

lazy val ivmExtension = (project in file("ivm-extension"))
  .dependsOn(ivmCompiler % "compile->compile;test->test")
  .enablePlugins(Antlr4Plugin)
  .settings(moduleName := runtimeTarget.moduleName)
  .settings(commonSettings: _*)
  .settings(assemblySettings: _*)
  .settings(packagedAssemblyGuardSettings: _*)
  .settings(mavenPublishSettings: _*)
  .settings(addArtifact(assembly / artifact, assembly))
  .settings(libraryDependencies ++= Dependencies.extension)
  .settings(
    Antlr4 / antlr4PackageName := Some("org.openivm.spark.parser.gen"),
    Antlr4 / antlr4Version     := antlrV,
    Antlr4 / antlr4GenListener := true,
    Antlr4 / antlr4GenVisitor  := true
  )
  .settings(
    Test / envVars ++= Map(
      "OPENIVM_EXTENSION_PATH" -> openIvmExtensionPath,
      "OPENIVM_CLI_PATH"       -> openIvmCliPath
    )
  )
  .settings(
    // Bake the DuckDB CLI, the OpenIVM extension and the C++ runtime they load
    // (libstdc++ and libgcc_s) into the assembly JAR. Without the runtime, hosts with an
    // older or no libstdc++ (Fabric runtimes) cannot start the compiler.
    Compile / resourceGenerators += Def.task {
      sys.env.get("OPENIVM_NATIVE_DIR").filter(_.nonEmpty) match {
        case None => Seq.empty[File]
        case Some(dir) =>
          val outDir = (Compile / resourceManaged).value / "openivm-native"
          IO.createDirectory(outDir)
          Seq("duckdb", "openivm.duckdb_extension", "libstdc++.so.6", "libgcc_s.so.1").map { name =>
            val src = file(dir) / name
            if (!src.exists())
              sys.error(s"OPENIVM_NATIVE_DIR set but missing native file: $src; rebuild the devcontainer image")
            val dst = outDir / name
            IO.copyFile(src, dst, preserveLastModified = true)
            dst
          }
      }
    }.taskValue
  )

// A JAR of its own: it needs nothing but Spark, and the engine's JAR stays the same with and without it.
lazy val ivmAutoscaler = (project in file("ivm-autoscaler"))
  .settings(moduleName := "openivm-spark-autoscaler")
  .settings(commonSettings: _*)
  .settings(libraryDependencies ++= Dependencies.autoscaler)
  .settings(publish / skip := true)

lazy val ivmIt = (project in file("ivm-it"))
  .dependsOn(ivmExtension % "compile->compile;test->test")
  .settings(commonSettings: _*)
  .settings(parallelForkSettings: _*)
  .settings(libraryDependencies ++= Dependencies.it)
  .settings(
    Test / test / testOptions += Tests
      .Argument(TestFrameworks.ScalaTest, "-l", "org.openivm.spark.tags.MicroBenchmark"),
    Test / test / testOptions += Tests.Argument(TestFrameworks.ScalaTest, "-l", "org.openivm.spark.tags.StateGuardPerf")
  )
  .settings(publish / skip := true)
