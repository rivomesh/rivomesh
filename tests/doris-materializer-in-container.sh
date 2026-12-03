#!/usr/bin/env bash
set -euo pipefail
artifact="${RIVOMESH_DORIS_ARTIFACT:-runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar}"
mkdir -p target/doris-native-tests
javac -cp "$artifact" -d target/doris-native-tests tests/doris/DorisMaterializerAcceptance.java
java -Xmx256m -cp "$artifact:target/doris-native-tests" io.github.rivomesh.cdc.DorisMaterializerAcceptance "$@"
