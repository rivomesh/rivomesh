#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../../.."
jar=${1:?application JAR}
previous=${2:?baseline JAR}
out=${3:-target/fidelity-sql}
mkdir -p "$out"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
shasum -a 256 "$jar" "$previous" >"$out/artifacts.sha256"
javac -proc:none -cp "$jar" -d "$work" tests/fidelity/sql/*.java
cp="$work:$jar"
{
    java -ea -cp "$cp" io.github.rivomesh.GaussImages
    java -ea -cp "$cp" io.github.rivomesh.SlotTypes
    java -ea -cp "$cp" io.github.rivomesh.VariantFrames
    java -ea -cp "$cp" SqlMatrix
    for phase in journal commit resume verify; do
        java -ea -cp "$cp" Reopen "$work" "$phase"
    done
    python3 tests/fidelity/sql/pg.py "$cp"
    python3 tests/postgres-native-type-pairing.py --artifact "$jar" --baseline-artifact "$previous"
    python3 tests/fixtures/workspace/db2_pages.py "$jar"
    python3 tests/fixtures/workspace/db2_images.py "$jar"
} 2>&1 | tee "$out/check.log"
