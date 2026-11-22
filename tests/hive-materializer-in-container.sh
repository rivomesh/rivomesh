#!/usr/bin/env bash
set -euo pipefail
artifact=${RIVOMESH_TEST_ARTIFACT:-sync-app/target/rivomesh-app-0.1.0-SNAPSHOT.jar}
classes="$RIVOMESH_HIVE_DIR/classes"
mkdir -p "$classes"
javac --release 21 -cp "$artifact" -d "$classes" tests/hive/HiveMaterializerAcceptance.java
java -Xmx384m -cp "$artifact:$classes" io.github.rivomesh.cdc.HiveMaterializerAcceptance
