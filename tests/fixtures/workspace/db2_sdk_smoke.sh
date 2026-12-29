#!/usr/bin/env bash
# Isolated client smoke. No Db2 server or external connection is used.
set -euo pipefail
cd "$(dirname "$0")/../../.."
[[ ${RIVOMESH_DB2_LICENSE:-} == accept ]] || { echo 'Confirm the IBM license before running.' >&2; exit 2; }
jar=$(realpath "${1:?Expected a packaged RivoMesh JAR}")
work=$(mktemp -d)
project="rm-sdk-check-$$"
export RIVOMESH_TOKEN
RIVOMESH_TOKEN=$(openssl rand -hex 24)
compose=(docker compose -p "$project" -f deploy/docker-compose.yml -f deploy/db2-sdk.yml -f "$work/isolated.yml")
cleanup() {
  "${compose[@]}" down -v >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT
cat > "$work/isolated.yml" <<'YAML'
services:
  db2-sdk:
    network_mode: none
    restart: "no"
YAML
mkdir "$work/client"
javac --release 21 -proc:none -cp "$jar" -d "$work/client" tests/fixtures/workspace/{Db2Continuous,NativeDelivery}.java
"${compose[@]}" build db2-sdk
"${compose[@]}" up --no-build --wait --wait-timeout 60 db2-sdk
docker run --network none --rm --user 10001:10001 \
  -v "${project}_db2-reader-socket:/run/rm-sdk:ro" -v "$jar:/app.jar:ro" -v "$work/client:/classes:ro" \
  -e RIVOMESH_DB2_SDK_SOCKET=/run/rm-sdk/db2.sock eclipse-temurin:21-jre-jammy \
  java -cp /app.jar:/classes Db2Continuous /tmp reject DB2_SDK_CONNECT
echo 'PASS Db2 SDK startup, private socket and expected isolated login rejection'
