# Development

## Layout

```text
spark-ext/
├── build.sbt
├── project/{Dependencies.scala, Settings.scala, plugins.sbt, build.properties}
├── .sbtopts, .scalafmt.conf
├── docs/              # focused usage and development guides
├── ivm-executor/      # executor-side classes (DeltaStagingExec, MergeWriterExec)
├── ivm-common/        # library: catalogs, metadata, assemblers, FeatureGate
├── ivm-compiler/      # OpenIvmCompiler (DuckDB CLI) + LptsSparkDialect
├── ivm-extension/     # SparkSessionExtensions entry + ANTLR grammar + commands + rules
├── ivm-it/            # integration tests + 100-spec parity suite vs openivm
└── dev/
    ├── run.sh         # implementation behind the spark-ext Nx targets
    ├── dev.sh         # retained legacy wrapper
    ├── verify-native.sh # native binding smoke check used by verify
    ├── docker/        # multi-stage Dockerfile + docker-compose.yml
    ├── pins.env       # shared OpenIVM / LPTS / DuckDB pins
    └── targets/       # target-specific Spark / Delta / Scala / JDK pins
```

## Dev loop (prebuilt devcontainer + Nx)

The host starts with Docker, Git, and Bash. From the repository root, install
the pinned Node/npm launcher and locked Nx tooling:

```bash
./contrib/bootstrap-dev-env.sh
npx --no-install nx run devcontainer:up
```

Bootstrap pulls the pinned public image anonymously; it does not implicitly
build a replacement image when a pull fails. The image supplies the per-target
Python/Py4J dependencies, so runtime validation does not install them with pip.

Topic guides in `spark-ext/docs/` and `experiments/darwin/docs/` use
`SCREAMING_CASE.md` filenames. Both `spark-ext:lint` and `spark-ext:verify`
enforce this naming convention before invoking sbt.

Run the standard targets inside the devcontainer:

```bash
npx --no-install nx run devcontainer:exec -- \
  npx --no-install nx run spark-ext:lint

npx --no-install nx run devcontainer:exec -- \
  npx --no-install nx run spark-ext:build --configuration=spark-3.5

npx --no-install nx run devcontainer:exec -- \
  npx --no-install nx run spark-ext:test --configuration=spark-4.1

npx --no-install nx run devcontainer:exec -- \
  npx --no-install nx run spark-ext:verify-all
```

Inside an attached VS Code devcontainer, omit the outer `devcontainer:exec`
and run the same Nx targets directly. Nx delegates to
`spark-ext/dev/run.sh`; do not invoke that implementation directly.
`spark-ext/dev/dev.sh` remains only as a Compose-compatible legacy wrapper and
for commands without Nx targets, including `publish`, `publish-all`, and
`pins-fix`.

`publish` reads `MAVEN_URL` and `MAVEN_PAT` from the gitignored root `.env`,
computes one immutable version as
`<epoch>.<working-tree-content-hash-int>.0`, and uses native sbt publishing to
upload the assembly classifier. `publish` uses the selected target; `publish-all`
uses one version for both coordinates:

```text
org.openivm:ivmextension-spark-3.5_2.12:jar:assembly:<version>
ivmextension-spark-3.5_2.12-<version>-assembly.jar

org.openivm:ivmextension-spark-4.1_2.13:jar:assembly:<version>
ivmextension-spark-4.1_2.13-<version>-assembly.jar
```

The content hash covers every tracked file plus every untracked, non-ignored
file, so publishing completed but not-yet-committed feature work cannot reuse
the identity of an older source tree. Ignored credentials, build outputs,
`.temp/`, and `.research/` remain excluded.

The feed contract is intentionally assembly-only: the thin main jar is not
published. The generated POM retains only Spark/Delta/SLF4J dependencies marked
`provided`; internal OpenIVM modules and other compile dependencies are already
inside the fat jar. Consumers must request the `assembly` classifier rather
than the unclassified artifact. Local `ivmExtension/assembly` output retains the
legacy `ivmExtension-<version>-assembly.jar` filename used by existing image
builds; Maven artifact metadata publishes the same bytes under the lowercase,
Scala-suffixed filename shown above.
Copy `.env.example` to `.env` and populate the private-feed values before use.

### Tagged Maven releases

Creating a tag `vX.Y.Z` (three non-negative integers without leading zeroes)
publishes both assembly coordinates above at version `X.Y.Z` to
`https://maven.pkg.github.com/openivm/openivm-spark`. The same two JARs are
attached to the GitHub Release. A `release:` PR title alone does not publish.
The workflow uses its repository `GITHUB_TOKEN`; the timestamp-based private
feed publisher is unchanged. Treat release tags and package versions as
immutable. If publication fails partway, check both coordinates before
retrying; the workflow creates the Release only after both uploads succeed.

For example, a Maven consumer of Spark 4.1 selects
`org.openivm:ivmextension-spark-4.1_2.13:jar:assembly:X.Y.Z`. Configure the
GitHub Packages repository and authenticate for package reads. GitHub
Packages is not Maven Central: Central would additionally require a verified
namespace, Central Portal credentials and deployment, signed artifacts,
sources and Javadoc JARs, and a POM with project, license, developer and SCM
metadata.

For Linux x86-64 glibc deployments with an upload size limit, an opt-in
assembly omits RocksDB JNI libraries for other platforms while retaining
`librocksdbjni-linux64.so` and all other assembly entries:

```bash
OPENIVM_ASSEMBLY_LINUX_AMD64=1 npx --no-install nx run spark-ext:assembly --configuration=spark-4.1
```

This artifact is not suitable for other architectures, operating systems, or
musl-based Linux. The default assembly remains multi-platform.

Every assembly checks the compiler version in the bundled DuckDB extension's
footer against `dev/pins.env`, including when sbt reuses a cached JAR. A stale
native directory or JAR therefore fails the build before publication.

Every SBT publication entrypoint (`publish`, `publishLocal`, and `publishM2`)
first builds the final shaded assembly and initializes
`org.openivm.spark.parser.gen.IvmSqlBaseLexer` in an isolated classloader whose
only application artifact is that JAR. This forces serialized-ATN
deserialization before any upload or local publication. Target-dependent ANTLR
outputs and task caches live under runtime-and-ANTLR-version-specific target
directories, so switching runtimes cannot reuse generated sources.
The runner removes the obsolete `target/scala-2.12` and `target/scala-2.13`
extension directories before starting SBT so stale pre-isolation assemblies
cannot be selected by downstream JAR discovery.

For an explicitly requested pre-test publication, export the private-feed
values from the gitignored root `.env`, compute one immutable version using the
content-hash convention above, and invoke the guarded SBT publication through
Nx:

```bash
PACKAGE_VERSION="$VERSION" npx --no-install nx run spark-ext:assembly --configuration=spark-3.5 -- \
  'ivmExtension/publish'
PACKAGE_VERSION="$VERSION" npx --no-install nx run spark-ext:assembly --configuration=spark-4.1 -- \
  'ivmExtension/publish'
```

Run these sequentially because the runtimes share the SBT meta-build tree.
The packaged-assembly guard still runs even when ordinary tests are skipped.
Verify both feed coordinates and report the shared version as **unverified**
before executing tests. After publication run the normal validation; if source
changes, publish a new version rather than overwriting the old one. This opt-in
administrative sequence does not replace the canonical publisher.

`spark-ext:verify` is the canonical one-target command. It first runs
`pins-sync` (cloning any missing `.temp/{openivm,lpts,ivm-bench}` checkouts,
fetching origin, and aligning each to its pinned branch, plus shallow-cloning
the read-only `.temp/{spark,delta}` upstream references at their pinned release
tags), then lints, compiles, assembles the fat jar, runs the packaged-assembly
guard plus its incompatible-ATN regression, and runs every unit, integration,
and parity suite in one sbt JVM. The existing verify path also invokes
`dev/verify-native.sh` for native binding validation; use Nx rather than
running that helper directly. `spark-ext:verify-all` runs that pipeline for
both targets and fails if they discover different tests.

For the local state-guard experiment, run the existing
`spark-ext:state-guard-perf` target in the devcontainer; there is no separate
workflow dispatch. See the [Darwin running guide](../../experiments/darwin/docs/RUNNING_LANES.md)
for trusted evaluator setup and the distinction between a suite run and a
scored, interleaved candidate evaluation.

`pins-sync` exits non-zero only when a pinned repo or branch is missing on
GitHub (or `.temp/` is corrupt). Drift between the local HEAD and the pinned
COMMIT — or between the `ivm-bench` Dockerfile's `ARG OPENIVM_/LPTS_*`
defaults and `pins.env` — is reported as a `⚠ WARNING` but does not block
`verify`. Bumping any pinned SHA therefore requires editing **both**
`spark-ext/dev/pins.env` **and** the matching `ARG` in
`.temp/ivm-bench/src/containers/spark-openivm-build/Dockerfile`.

`pins-fix` automates that bump end-to-end. Given any combination of
uncommitted changes across `openivm-spark` and `.temp/{openivm,lpts,
ivm-bench}`, it commits each working tree, pushes to `origin/<branch>`
(refusing `main` / `master` / detached HEAD in any of the four repos, and
aborting on rebase conflicts), then deterministically rewrites
`spark-ext/dev/pins.env` and the `ivm-bench` Dockerfile `ARG` defaults so the
next `pins-sync` reports `✓` green. The ordering is designed around the
chicken-and-egg where bumping `IVM_BENCH_COMMIT` advances `openivm-spark`
origin past whatever was just baked into Dockerfile `OPENIVM_SPARK_COMMIT`:
the final pin lags by exactly one commit whose only diff is `pins.env`,
which `pins-sync` accepts as a "benign lag". The command is idempotent —
running it on an already-aligned tree is a no-op.

### Environment variables

| Variable                    | Default            | Scope   | Effect                                                                                                     |
| --------------------------- | ------------------ | ------- | ---------------------------------------------------------------------------------------------------------- |
| `OPENIVM_TEST_FORKS`        | build default      | tests   | Positive fork cap forwarded as `openivm.test.forks`.                                                       |
| `OPENIVM_TEST_LOG_ROOT`     | repository `.logs` | tests   | Parent for `.logs/test-<timestamp>/` and the per-fork debug logs.                                          |
| `PRE_CLEAN`                 | `0`                | legacy  | `dev.sh` only: when `1`, removes running Docker containers before the retained Compose-compatible command. |
| `openivm.test.forks` (`-D`) | `32`               | sbt JVM | Direct system-property override, for example `spark-ext:verify -- -Dopenivm.test.forks=8`.                 |

The normal development and CI image is
`ghcr.io/openivm/openivm-spark-devcontainer:<content-hash>`. The tag
covers the devcontainer definition, npm lockfile, SBT build definitions, native
pins, and target pins. `DUCKDB_REF` and `DUCKDB_COMMIT` in `pins.env`
select the same DuckDB release for the official CLI and native
extension. The compiler dynamically loads the extension through the CLI; the
project does not use DuckDB JDBC. The image also ships the `libstdc++.so.6`
and `libgcc_s.so.1` the CLI loads, and assembly builds fail unless
`OPENIVM_NATIVE_DIR` provides both beside `duckdb` and `openivm.duckdb_extension`.
`NATIVE_BUILD_JOBS` bounds native build parallelism (default 16); lower it on
shared builders.
