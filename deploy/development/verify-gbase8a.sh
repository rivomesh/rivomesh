#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
umask 077
mode="${1:-model}"
case "$mode" in
  model|native) ;;
  *) printf '%s\n' 'Usage: deploy/development/verify-gbase8a.sh [model|native]' >&2; exit 2 ;;
esac
output="target/rivomesh-dev/gbase8a-$mode"
mkdir -p "$output/classes"
container=rivomesh-dev-rivomesh-1
fixture="rivomesh-gbase8a-model-$$"
sandbox="/tmp/$fixture"
java_compiler=javac
if [[ -n "${JAVA_HOME:-}" ]]; then java_compiler="$JAVA_HOME/bin/javac"; fi
restarter=""

cleanup() {
  if [[ -n "$restarter" ]]; then kill "$restarter" 2>/dev/null || true; fi
  if [[ "$mode" == model ]]; then docker rm -fv "$fixture" >/dev/null 2>&1 || true; fi
  docker exec "$container" rm -r "$sandbox" >/dev/null 2>&1 || true
  python3 -c 'from pathlib import Path; import sys; Path(sys.argv[1]).unlink(missing_ok=True)' "$output/deployed.jar"
}
trap cleanup EXIT

docker cp "$container:/app/rivomesh.jar" "$output/deployed.jar"
"$java_compiler" --release 21 -cp "$output/deployed.jar" -d "$output/classes" tests/gbase8a/Gbase8aPublicationAcceptance.java
chmod -R a+rX "$output/classes"
docker exec "$container" mkdir "$sandbox"
docker cp "$output/classes/." "$container:$sandbox"

jvm=(-Djava.io.tmpdir="$sandbox")
if [[ "$mode" == model ]]; then
  export POSTGRES_PASSWORD
  POSTGRES_PASSWORD=$(openssl rand -hex 24)
  docker run -d --pull=never --name "$fixture" --network rivomesh-dev_default \
    -e POSTGRES_PASSWORD postgres:17.12 >/dev/null
  for i in $(seq 1 45); do
    if docker exec "$fixture" pg_isready -q -h 127.0.0.1; then break; fi
    sleep 1
  done
  docker exec "$fixture" pg_isready -h 127.0.0.1
  export RIVO_GBASE8A_PASSWORD="$POSTGRES_PASSWORD"
  export RIVO_GBASE8A_USER=postgres
  export RIVO_GBASE8A_URL="jdbc:postgresql://$fixture:5432/postgres"
  jvm+=(-Drivo.gbase8a.restartDirectory="$sandbox")
  (
    for attempt in $(seq 1 60); do
      if docker exec "$container" test -f "$sandbox/restart-request"; then
        docker kill "$fixture" >/dev/null
        test "$(docker inspect --format '{{.State.Running}}' "$fixture")" = false
        docker start "$fixture" >/dev/null
        for startup in $(seq 1 30); do
          if docker exec "$fixture" pg_isready -q -h 127.0.0.1; then
            docker exec "$container" touch "$sandbox/restart-complete"
            exit 0
          fi
          sleep 1
        done
        exit 1
      fi
      sleep 1
    done
    exit 1
  ) &
  restarter=$!
else
  : "${RIVO_GBASE8A_URL:?Set the JDBC URL for a disposable GBase 8a cluster accessible from Docker}"
  : "${RIVO_GBASE8A_USER:?Set the GBase 8a fixture user}"
  : "${RIVO_GBASE8A_PASSWORD:?Set the GBase 8a fixture password}"
fi
docker exec -e RIVO_GBASE8A_URL -e RIVO_GBASE8A_USER -e RIVO_GBASE8A_PASSWORD "$container" \
  java "${jvm[@]}" -cp "$sandbox:/app/rivomesh.jar:/app/drivers/*" io.github.rivomesh.cdc.Gbase8aPublicationAcceptance "$mode" | tee "$output/result.log"
if [[ -n "$restarter" ]]; then
  wait "$restarter"
  restarter=""
fi
docker exec "$container" sha256sum /app/rivomesh.jar > "$output/artifact.sha256"
