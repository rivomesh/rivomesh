#!/usr/bin/env bash
set -euo pipefail
artifact=${RIVOMESH_TEST_ARTIFACT:-sync-app/target/rivomesh-app-0.1.0-SNAPSHOT.jar}
classes="$RIVOMESH_HIVE_DIR/classes"
mkdir -p "$classes"
javac --release 21 -cp "$artifact" -d "$classes" tests/hive/HivePipelineAcceptance.java
if [ "${RIVOMESH_HIVE_TLS:-false}" = true ]; then
    java -Xmx384m -Djavax.net.ssl.trustStore="$JAVA_HOME/lib/security/cacerts" -cp "$artifact:$classes" \
        io.github.rivomesh.acceptance.HivePipelineAcceptance reject-untrusted
fi
java -Xmx384m -cp "$artifact:$classes" io.github.rivomesh.acceptance.HivePipelineAcceptance
