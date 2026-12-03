#!/usr/bin/env bash
set -euo pipefail
artifact="${RIVOMESH_DORIS_ARTIFACT:-/project/runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar}"
classes="${RIVOMESH_DORIS_DIR}/classes"
mkdir -p "$classes"
javac -cp "$artifact" -d "$classes" tests/doris/DorisPipelineAcceptance.java
java -Xmx256m -cp "$artifact:$classes" io.github.rivomesh.acceptance.DorisPipelineAcceptance
