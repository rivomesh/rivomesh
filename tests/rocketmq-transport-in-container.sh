#!/usr/bin/env bash
set -euo pipefail
./build/maven -B -s build/settings.xml -DskipTests package
java -cp runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar:connectors/products/messaging/rocketmq/target/test-classes \
    io.github.rivomesh.transport.rocketmq.RocketTransportAcceptance
java -cp runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar:connectors/products/messaging/rocketmq/target/test-classes \
    io.github.rivomesh.transport.rocketmq.RocketTransportAcceptance queues
