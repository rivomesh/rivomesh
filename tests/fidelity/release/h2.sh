#!/usr/bin/env bash
# One persistent journal and business file, each phase in a fresh JVM.
set -euo pipefail
candidate=${1:?candidate JAR}
previous=${2:?previous JAR}
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
javac -proc:none -cp "$candidate" -d "$out" tests/fidelity/sql/*.java
run() { java -ea -cp "$out:$1" Reopen "$out" "$2"; }
run "$previous" journal
run "$candidate" commit
run "$previous" resume
run "$candidate" verify
echo "COMPAT H2 previous -> candidate -> previous -> candidate"
