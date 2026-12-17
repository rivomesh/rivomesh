#!/bin/sh
# Requires the local postgres:17.12 image. Creates a disposable loopback-only database.
set -eu
cd "$(dirname "$0")/.."
export RIVOMESH_TENANT_POSTGRES_TEST=1
export JAVA_TOOL_OPTIONS="${JAVA_TOOL_OPTIONS:-} -Dh2.bindAddress=127.0.0.1"
exec ./build/maven -s build/settings.xml test -Dtest=TenantPostgresRecoveryTest -Dsurefire.failIfNoSpecifiedTests=false "$@"
