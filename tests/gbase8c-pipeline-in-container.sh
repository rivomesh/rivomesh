#!/usr/bin/env bash
set -euo pipefail
mkdir -p target/gbase8c-pipeline-tests
artifact=${RIVOMESH_TEST_ARTIFACT:-runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar}
javac -cp "$artifact" -d target/gbase8c-pipeline-tests tests/gbase8c/Gbase8cPipelineAcceptance.java
java -Xmx256m -cp "$artifact":target/gbase8c-pipeline-tests io.github.rivomesh.acceptance.Gbase8cPipelineAcceptance
