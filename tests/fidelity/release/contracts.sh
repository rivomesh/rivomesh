#!/usr/bin/env bash
set -euo pipefail
jar=${1:?candidate JAR}
here=$(cd "$(dirname "$0")" && pwd)
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
repo=$HOME/.m2/repository
cp=$jar
for path in "$repo"/org/junit/{platform/*/1.11.0,jupiter/*/5.11.0}/*.jar "$repo"/org/apiguardian/apiguardian-api/1.1.2/*.jar "$repo"/org/opentest4j/opentest4j/1.3.0/*.jar; do
    cp="$cp:$path"
done
classes=(cdc.ReservedFidelityTest platform.FidelityEvidenceTest PipelineFidelityTest)
tests=()
sources=(tests/connectors/PipelineConfigTest.java)
for c in "${classes[@]}";do
    tests+=("io.github.rivomesh.$c")
    sources+=("runtime/src/test/java/io/github/rivomesh/${c//.//}.java")
done
javac -proc:none -cp "$cp" -d "$out" "$here/CandidateContracts.java" "${sources[@]}"
for name in "${tests[@]}"; do
    java -ea -cp "$out:$cp" CandidateContracts "$name"
    echo "PASS $name"
done
