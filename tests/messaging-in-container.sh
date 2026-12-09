#!/usr/bin/env bash
set -euo pipefail
# Package first: every integration worker executes the distributable shaded JAR.
./build/maven -B -s build/settings.xml -DskipTests package
./build/maven -B -s build/settings.xml -Dsync.messaging.integration=true \
    -Dsync.test.jar=/project/runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
    -DtestSuite=messaging \
    -Dtest=MessagePipelineIntegrationTest,RedisMessagePublisherIntegrationTest,RedisPipelineConfigTest,MessageSinkTest,PipelineConfigTest,PlatformTest,JournalTest,NormalizationTest,FanoutDispatcherTest \
    -Dsurefire.failIfNoSpecifiedTests=false verify
