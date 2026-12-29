#!/bin/sh
# Isolated host + adapter contract check against a JDK 21 application classpath.
set -eu
cd "$(dirname "$0")/../../.."
jar=${1:?provide a packaged application jar}
scratch=$(mktemp -d)
trap 'python3 -c "import shutil,sys; shutil.rmtree(sys.argv[1])" "$scratch"' EXIT
platform=runtime/src/main/java/io/github/rivomesh/platform
javac --release 21 -proc:none -cp "$jar" -d "$scratch" \
  connector-api/src/main/java/io/github/rivomesh/api/WorkspaceObservation.java \
  "$platform/ObservationLease.java" "$platform/WorkspaceExtensions.java" \
  tests/fixtures/workspace/ObservationProbe.java
java -ea -cp "$scratch:$jar" io.github.rivomesh.platform.ObservationProbe
