#!/usr/bin/env bash
set -euo pipefail
./build/maven -B -s build/settings.xml -DskipTests package
# The current release JAR contains both core and private SDK; do not shadow it with old classes.
java -cp runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar:connectors/products/messaging/pulsar/target/test-classes \
    io.github.rivomesh.transport.pulsar.PulsarTransportAcceptance
