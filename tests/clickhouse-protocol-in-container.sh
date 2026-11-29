#!/usr/bin/env bash
set -euo pipefail
mkdir -p target/clickhouse-protocol-tests
javac -cp runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar -d target/clickhouse-protocol-tests \
  runtime/src/test/java/io/github/rivomesh/cdc/ClickHouseProtocolAcceptance.java
java -cp runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar:target/clickhouse-protocol-tests \
  io.github.rivomesh.cdc.ClickHouseProtocolAcceptance
