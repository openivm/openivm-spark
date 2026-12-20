#!/usr/bin/env bash
set -euo pipefail

source .devcontainer/toolchain.env
test "$(specular --version)" = "specular $SPECULAR_VERSION"
mvn --version | grep -F "Apache Maven $MAVEN_VERSION "
test "$JAVA_HOME" = /opt/java/jdk-17
work="$(mktemp -d)"
trap 'rm -r "$work"' EXIT
cd "$work"
specular setup --check | tee check.log
tools="$(sed -n 's/^Tools: //p' check.log)"
test -d "$tools/lib"

cat > Cycle.tla <<'TLA'
---- MODULE Cycle ----
EXTENDS Naturals
VARIABLE x
Init == x = 0
Next == x' = (x + 1) % 3
Bounded == x \in 0..2
====
TLA
printf 'INIT Init\nNEXT Next\nINVARIANT Bounded\n' > Cycle.cfg
/opt/java/jdk-21/bin/java -Xmx256m -cp "$tools/lib/*" tlc2.TLC -workers 1 Cycle.tla \
  | grep -F '3 distinct states'
