# Runtime support

| Target      | Spark | Delta | Scala   | Java | Maven artifact                |
| ----------- | ----- | ----- | ------- | ---- | ----------------------------- |
| `spark-3.5` | 3.5.1 | 3.2.0 | 2.12.17 | 17   | `ivmextension-spark-3.5_2.12` |
| `spark-4.1` | 4.1.0 | 4.2.0 | 2.13.17 | 21   | `ivmextension-spark-4.1_2.13` |

Spark 3.5 remains the default for every developer command that omits `--target`.

## Native compiler

Assembly jars bundle the Linux x86-64 native compiler: the official DuckDB CLI,
the OpenIVM extension and the C++ runtime they load, `libstdc++.so.6` from
Ubuntu 22.04 (GCC 12) and `libgcc_s.so.1` from Ubuntu 20.04 (GCC 10). The
Spark driver extracts all four to `/tmp/openivm-assets-<application-id>` and
starts the CLI with that directory first on its `LD_LIBRARY_PATH`. The JVM's
own library path is unchanged. The compiler therefore works whatever C++
runtime version the host ships, and needs no library-path setting.

A host needs:

- Linux x86-64 with glibc 2.34 or newer;
- the distribution's `libstdc++.so.6` and `libgcc_s.so.1`, of any version,
  for RocksDB's JNI library, which the driver loads;
- an executable `/tmp` on the driver.

The glibc floor is the highest `GLIBC_` symbol version any x86-64 file in the
jar needs, measured with `objdump -T`: 2.12 for RocksDB's JNI library, 2.14
for `libgcc_s.so.1`, 2.25 for the CLI and 2.34 for the extension and
`libstdc++.so.6`. Newer `libgcc_s.so.1` builds, Ubuntu 22.04's included, need
2.35, so the jar ships Ubuntu 20.04's; the other files only need its
`GCC_4.2.0` symbols. Supported hosts include Fabric Runtime 1.3 (CBL-Mariner
2.0) and 2.0 (Azure Linux 3.0), Ubuntu 22.04 and newer, RHEL 9, and Amazon
Linux 2023 (EMR 7). The devcontainer image build checks the floor on RHEL 9
after removing its own libstdc++ and libgcc_s.

Use the pinned, prebuilt devcontainer rather than host-installed Java, Scala,
Spark or Delta; see [development](DEVELOPMENT.md) and [activation](ACTIVATION.md).
