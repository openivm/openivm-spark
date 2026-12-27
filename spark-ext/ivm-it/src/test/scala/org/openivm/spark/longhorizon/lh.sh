#!/usr/bin/env bash
# Long-horizon harness driver. Run INSIDE the openivm-spark devcontainer from the repo root.
#   bash lh.sh build                       # compile ivm-it tests, snapshot a stable classpath
#   bash lh.sh launch <lane> <profile> <from> <to> [seed] [extra key=value ...]
#   bash lh.sh status                      # one line per lane: last summary row
#   bash lh.sh stop <lane>
set -euo pipefail
REPO="${REPO:-$(pwd)}"
LH="${LH:-$REPO/.temp/lh}"
mkdir -p "$LH"
LH_SPARK="${LH_SPARK:-3.5}"
if [[ "$LH_SPARK" == 4.1 ]]; then export JAVA_HOME="${OPENIVM_JAVA_HOME_SPARK_41:-$JAVA_HOME}"
else export JAVA_HOME="${OPENIVM_JAVA_HOME_SPARK_35:-$JAVA_HOME}"; fi
export PATH="$JAVA_HOME/bin:$PATH"
export OPENIVM_NATIVE_DIR="${OPENIVM_NATIVE_DIR:-/opt/openivm}"
export OPENIVM_CLI_PATH="${OPENIVM_CLI_PATH:-$OPENIVM_NATIVE_DIR/duckdb}"
export OPENIVM_EXTENSION_PATH="${OPENIVM_EXTENSION_PATH:-$OPENIVM_NATIVE_DIR/openivm.duckdb_extension}"
JOPTS="$(grep -oE '^-J--add-(opens|exports)=.*' "$REPO/spark-ext/.sbtopts" | sed 's/^-J//' | xargs)"

snapshot_cp() { # $1 = label, $2 = raw classpath
  local label="$1" raw="$2"
  local out="$LH/cp-$label" entry name parts=()
  rm -rf "$out"; mkdir -p "$out"
  IFS=':' read -ra entries <<< "$raw"
  for entry in "${entries[@]}"; do
    if [[ -d "$entry" ]]; then
      name="$(echo "${entry#"$REPO/"}" | tr '/' '_')"
      cp -a "$entry" "$out/$name"; parts+=("$out/$name")
    elif [[ -f "$entry" ]]; then
      parts+=("$entry")
    fi
  done
  (IFS=':'; echo "${parts[*]}") > "$LH/cp-$label.txt"
  echo "classpath $label: ${#parts[@]} entries"
}

# A classpath that runs the harness against another build's assembly: the assembly first, then every
# dependency of the current classpath except the OpenIVM modules' main classes.
cp_for() { # $1 = label, $2 = assembly jar
  local label="$1" jar="$2" kept
  mkdir -p "$LH/jars"; cp "$jar" "$LH/jars/$label.jar"
  kept="$(tr ':' '\n' < "$LH/cp-current.txt" \
    | grep -vE 'spark-ext_ivm-(common|compiler|extension|executor)_target|spark-ext_ivm-it_target_scala-[0-9.]+_classes$' \
    | paste -sd: -)"
  echo "$LH/jars/$label.jar:$kept" > "$LH/cp-$label.txt"
  echo "classpath $label: $(tr ':' '\n' < "$LH/cp-$label.txt" | wc -l) entries"
}

build() {
  cd "$REPO"
  npx --no-install nx run spark-ext:test --configuration="spark-$LH_SPARK" -- 'ivmIt/Test/compile'
  npx --no-install nx run spark-ext:test --configuration="spark-$LH_SPARK" -- 'export ivmIt/Test/fullClasspath' \
    | sed 's/\x1b\[[0-9;]*m//g' > "$LH/export.log"
  local raw
  raw="$(grep -E '^/.*\.jar' "$LH/export.log" | tail -1)"
  [[ -n "$raw" ]] || { echo "no classpath in export.log" >&2; exit 1; }
  snapshot_cp current "$raw"
  cat > "$LH/log4j2.properties" <<'EOF'
rootLogger.level = warn
rootLogger.appenderRef.stdout.ref = console
appender.console.type = Console
appender.console.name = console
appender.console.target = SYSTEM_ERR
appender.console.layout.type = PatternLayout
appender.console.layout.pattern = %d{HH:mm:ss.SSS} %p [%t] %c{1}: %m%n
logger.openivm.name = org.openivm
logger.openivm.level = info
EOF
}

launch() {
  local lane="$1" profile="$2" from="$3" to="$4" seed="${5:-1}"; shift 5 || shift $#
  local root="$LH/$lane"; mkdir -p "$root"
  # Its own session, so the lane outlives the shell or remote job that launched it.
  # shellcheck disable=SC2086
  setsid nohup java $JOPTS -Xmx768m -cp "$(cat "$LH/cp-current.txt")" org.openivm.spark.longhorizon.LhLauncher \
    root="$root" lane="$lane" from="$from" to="$to" seed="$seed" profile="$profile" "$@" \
    >> "$root/launcher.out" 2>&1 < /dev/null &
  echo $! > "$root/launcher.pid"
  echo "launched $lane pid $(cat "$root/launcher.pid")"
}

status() {
  for d in "$LH"/*/; do
    [[ -f "$d/summary.csv" ]] || continue
    local pid alive="dead"; pid="$(cat "$d/launcher.pid" 2>/dev/null || true)"
    [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null && alive="alive"
    echo "$(basename "$d") $alive cycles=$(wc -l < "$d/summary.csv") last=$(tail -1 "$d/summary.csv")"
    grep -h '"oracle":"fail"' "$d"/results/*.jsonl 2>/dev/null | head -3 | cut -c1-300 || true
  done
}

stop() { local pid; pid="$(cat "$LH/$1/launcher.pid")"; kill "$pid" && echo "stopped $1 ($pid)"; }

probe() { # $1 = root, $2 = cp label, then phase=... day=...
  local root="$1" label="$2"; shift 2
  mkdir -p "$root"
  # shellcheck disable=SC2086
  java $JOPTS -Xmx3g -Dlog4j2.configurationFile="file:$LH/log4j2.properties" -Dderby.stream.error.file="$root/derby.log" \
    -cp "$(cat "$LH/cp-$label.txt")" org.openivm.spark.longhorizon.LhUpgradeProbe root="$root" "$@" 2>>"$root/probe.err" \
    | grep -E '^LH_PROBE' || true
}

# One two-build cell: seed; CINE + REFRESH on build $1 at day 1; new rows and REFRESH on $1 at day 2; new rows;
# REFRESH on build $2 at days 3 and 4. Assemblies: spark-ext/ivm-extension/target/spark-3.5-antlr-4.9.3/scala-2.12/ivmExtension-0.1.0-SNAPSHOT-assembly.jar
b1() { # $1 = first label, $2 = second label, $3 = variant
  local first="$1" second="$2" variant="$3" root="$LH/b1-$1-to-$2-$3"
  rm -rf "$root"
  probe "$root" "$first" phase=seed "variant=$variant"
  probe "$root" "$first" phase=create day=1 "variant=$variant"
  # Build A must refresh a pending change once, so it writes the maintained-read state B then finds.
  probe "$root" "$first" phase=mutate "variant=$variant"
  probe "$root" "$first" phase=refresh day=2 "variant=$variant"
  probe "$root" "$first" phase=mutate "variant=$variant"
  probe "$root" "$second" phase=refresh day=3 "variant=$variant"
  probe "$root" "$second" phase=refresh day=4 "variant=$variant"
}

# A stopped-refresh cell across builds: each argument is <cp label>:<phase>[:<day>], one fresh application each
# (see LhRecoveryProbe). Prints only its LH_RECOVERY lines.
rcell() { # $1 = cell name, then phase specs
  local name="$1" root="$LH/rc-$1" spec label phase day; shift
  rm -rf "$root"; mkdir -p "$root"
  for spec in "$@"; do
    IFS=: read -r label phase day extra <<< "$spec"
    local -a more=()
    [[ -n "${extra:-}" ]] && IFS=, read -ra more <<< "$extra"
    echo "== $name $label $phase ${day:-}"
    # shellcheck disable=SC2086
    java $JOPTS -Xmx3g -Dlog4j2.configurationFile="file:$LH/log4j2.properties" -Dderby.stream.error.file="$root/derby.log" \
      -cp "$(cat "$LH/cp-$label.txt")" org.openivm.spark.longhorizon.LhRecoveryProbe root="$root" "phase=$phase" \
      ${day:+"day=$day"} "${more[@]}" 2>>"$root/probe.err" | grep -E '^LH_RECOVERY' || true
  done
}

# Streaming tables across builds in one state tree (see LhStreamProbe): each spec is label:phase[:cycle], one
# application each. SC_KEEP=1 continues an existing cell's tree, as a later upgrade or rollback does. SC_PROBE picks the
# probe, such as LhProdStreamProbe or LhBarrierProbe; SC_XMX its heap (default 3g).
scell() { # $1 = cell name, then phase specs
  local name="$1" root="${SC_ROOT:-$LH/sc-$1}" spec label phase cycle; shift
  [[ "${SC_KEEP:-0}" == 1 ]] || rm -rf "$root"
  mkdir -p "$root"
  for spec in "$@"; do
    IFS=: read -r label phase cycle extra <<< "$spec"
    local -a more=()
    [[ -n "${extra:-}" ]] && IFS=, read -ra more <<< "$extra"
    echo "== $name $label $phase ${cycle:-} ${extra:-}"
    # shellcheck disable=SC2086
    java $JOPTS -Xmx"${SC_XMX:-3g}" -Dlog4j2.configurationFile="file:$LH/log4j2.properties" -Dderby.stream.error.file="$root/derby.log" \
      -cp "$(cat "$LH/cp-$label.txt")" "org.openivm.spark.longhorizon.${SC_PROBE:-LhStreamProbe}" root="$root" "phase=$phase" \
      ${cycle:+"cycle=$cycle"} "${more[@]}" 2>>"$root/probe.err" | grep -E '^LH_(STREAM|BARRIER)' || true
  done
}

# Overlapping runs on one state-sync root (see LhTakeoverProbe). The zombie run is stopped inside its view's final
# write, as a long driver pause stops it; the successor takes its expired writer lease over and refreshes the same
# view, waiting at <hold> (apply|finalize|none); the zombie then resumes and its write lands; the next run refreshes
# and checks the view. Prints the cell's TAKEOVER and LH_TAKEOVER lines.
takeover() { # $1 = cell name, $2 = cp label, $3 = hold, [$4 = source rows]
  local name="$1" label="$2" hold="$3" rows="${4:-6000000}" root="$LH/tk-$1" cp table log n0 part zpid spid app
  rm -rf "$root"; mkdir -p "$root/markers"
  cp="$(cat "$LH/cp-$label.txt")"
  tk() { # $1 = role, then key=value arguments; replaces the calling subshell with the role's JVM
    local role="$1"; shift
    # shellcheck disable=SC2086
    exec java $JOPTS -Xmx3g -Dlog4j2.configurationFile="file:$LH/log4j2.properties" \
      -Dderby.stream.error.file="$root/derby-$role.log" -cp "$cp" org.openivm.spark.longhorizon.LhTakeoverProbe \
      root="$root" role="$role" "$@" > "$root/$role.out" 2> "$root/$role.err"
  }
  say() { echo "TAKEOVER $name $*"; }
  commits() { find "$log" -maxdepth 1 -name '*.json' | wc -l; }
  ( tk setup "rows=$rows" ) || { say "setup failed"; tail -3 "$root/setup.out"; return 1; }
  for app in zombie successor next; do
    cp -a "$root/metastore-setup" "$root/metastore-$app"; rm -f "$root/metastore-$app"/*.lck
  done
  ( tk zombie ) & zpid=$!
  until [[ -s "$root/markers/zombie-apply" ]]; do
    kill -0 "$zpid" 2>/dev/null || { say "zombie ended before its write"; cat "$root/zombie.out"; return 1; }
    sleep 0.02
  done
  table="$(cat "$root/markers/zombie-apply")"; log="$table/_delta_log"; n0="$(commits)"
  until part="$(find "$table" -maxdepth 1 -name 'part-*' -newer "$root/markers/zombie-apply" -print -quit)"; [[ -n "$part" ]]; do
    kill -0 "$zpid" 2>/dev/null || { say "zombie ended before its write was seen"; cat "$root/zombie.out"; return 1; }
    sleep 0.01
  done
  kill -STOP "$zpid"
  if [[ "$(commits)" != "$n0" ]]; then
    kill -CONT "$zpid"; wait "$zpid" || true; say "INVALID: the zombie committed before it stopped; raise rows"; return 1
  fi
  say "zombie stopped inside its final write: commits=$n0 first new file $(basename "$part")"
  ( tk successor "hold=$hold" ) & spid=$!
  if [[ "$hold" == none ]]; then
    wait "$spid" || true
  else
    until [[ -f "$root/markers/successor-$hold" ]]; do
      kill -0 "$spid" 2>/dev/null || { say "successor ended before $hold"; break; }
      sleep 0.05
    done
  fi
  say "zombie resumes: commits=$(commits)"
  kill -CONT "$zpid"; wait "$zpid" || true
  say "zombie ended: commits=$(commits)"
  touch "$root/markers/successor-go"
  wait "$spid" 2>/dev/null || true
  say "successor ended: commits=$(commits)"
  ( tk next ) || true
  grep -h '^LH_TAKEOVER' "$root/zombie.out" "$root/successor.out" "$root/next.out" || true
}

cmd="${1:-}"; shift || true
case "$cmd" in
  build) build ;;
  cp-for) cp_for "$@" ;;
  launch) launch "$@" ;;
  status) status ;;
  stop) stop "$@" ;;
  probe) probe "$@" ;;
  b1) b1 "$@" ;;
  rcell) rcell "$@" ;;
  scell) scell "$@" ;;
  takeover) takeover "$@" ;;
  *) echo "usage: lh.sh build|cp-for|launch|status|stop|probe|b1|rcell|scell|takeover" >&2; exit 2 ;;
esac
