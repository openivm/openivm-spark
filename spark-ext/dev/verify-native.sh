#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=pins.env
source "$SCRIPT_DIR/pins.env"

if [[ "${1:-}" == "--assembly" && $# == 2 ]]; then
    shopt -s nullglob
    jars=("$SCRIPT_DIR"/../ivm-extension/target/"$2"-antlr-*/scala-*/ivmExtension-"${PACKAGE_VERSION:-0.1.0-SNAPSHOT}"-assembly.jar)
    if (( ${#jars[@]} != 1 )); then
        echo "[verify-native] FATAL: expected one assembly JAR for $2; found ${#jars[@]}" >&2
        exit 1
    fi
    set -- "${jars[0]}"
fi
if (( $# == 1 )); then
    actual="$(python3 - "$1" <<'PY'
import sys, zipfile
with zipfile.ZipFile(sys.argv[1]) as jar, jar.open("openivm-native/openivm.duckdb_extension") as extension:
    extension.seek(-512, 2)
    footer = extension.read()
# DuckDB v2: eight reversed 32-byte fields; field 0 is magic and field 3 is extension_version.
if len(footer) != 512 or footer[224:256] != b"4".ljust(32, b"\0"):
    sys.exit("Invalid DuckDB extension footer: " + sys.argv[1])
print(footer[128:160].rstrip(b"\0").decode("ascii"))
PY
)"
elif (( $# == 0 )); then
    cli="${OPENIVM_CLI_PATH:-${OPENIVM_NATIVE_DIR:-/opt/openivm}/duckdb}"
    extension="${OPENIVM_EXTENSION_PATH:-${OPENIVM_NATIVE_DIR:-/opt/openivm}/openivm.duckdb_extension}"
    if [[ ! -x "$cli" || ! -f "$extension" ]]; then
        echo "[verify-native] FATAL: native CLI or extension is missing: $cli, $extension" >&2
        exit 1
    fi
    extension_sql="${extension//\'/\'\'}"
    actual="$("$cli" -init /dev/null -unsigned -noheader -csv -c \
        "LOAD '$extension_sql'; SELECT extension_version FROM duckdb_extensions() WHERE extension_name='openivm';")"
else
    echo "Usage: $0 [assembly.jar | --assembly <spark-target>]" >&2
    exit 2
fi
if [[ ! "$actual" =~ ^[0-9a-f]{7,40}$ || "$OPENIVM_COMMIT" != "$actual"* ]]; then
    echo "[verify-native] FATAL: ${1:-image} has '$actual'; pins.env requires $OPENIVM_COMMIT. Rebuild with the pinned native compiler." >&2
    exit 1
fi
echo "[verify-native] Native compiler matches source pin: $actual"
