#!/bin/sh
set -eu
artifact=${1:?Supply the packaged application JAR}
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
javac -proc:none -cp "$artifact" -d "$out" tests/fixtures/workspace/GaussGridProbe.java tests/fixtures/workspace/GridSnapshotBudgetProbe.java
java -cp "$out:$artifact" io.github.rivomesh.GaussGridProbe
java -cp "$out:$artifact" io.github.rivomesh.platform.GridSnapshotBudgetProbe
