#!/bin/sh
# Requires the local postgres:17.12 image. Creates a disposable loopback-only database.
set -eu
cd "$(dirname "$0")/.."
export RIVOMESH_TENANT_POSTGRES_TEST=1
# For offline target addition, provide mysql:8.4 locally and set RIVOMESH_TEST_REDIS_SERVER to the redis-server executable.
# Set RIVOMESH_CHROME to a local Chrome binary for the cross-peer browser matrix.
export RIVOMESH_BROWSER_SCRIPT="$PWD/tests/ui/browser-ratis-tenant.mjs"
export JAVA_TOOL_OPTIONS="${JAVA_TOOL_OPTIONS:-} -Dh2.bindAddress=127.0.0.1"
exec ./build/maven -s build/settings.xml test -Dtest=TenantPostgresRecoveryTest -Dsurefire.failIfNoSpecifiedTests=false "$@"
