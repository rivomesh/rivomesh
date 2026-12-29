#!/usr/bin/env bash
# Only disposable local services. No credentials or ports inherited from application configuration.
set -euo pipefail
jar=${1:?pass the packaged runtime jar}
work=$(mktemp -d)
cleanup() {
  if [[ -n ${server:-} ]]; then kill "$server" 2>/dev/null || true; wait "$server" || true; fi
  if [[ -n ${container:-} ]]; then docker rm -f "$container" >/dev/null; fi
  rm -rf "$work"
}
trap cleanup EXIT
export RIVOMESH_TEST_OUTBOX_STORE="$work"
export OUTBOX_PASSWORD=$(openssl rand -hex 24)
export POSTGRES_PASSWORD=$(openssl rand -hex 24)
export RIVOMESH_FIXTURE_PG_PASSWORD="$POSTGRES_PASSWORD"
javac -cp "$jar" -d "$work" "$(dirname "$0")/fixtures/workspace/OutboxProbe.java"
server_cp="$jar"
if [[ ${2:-} = --h2-trigger ]]; then
  javac -cp "$jar" -d "$work" "$(dirname "$0")/../connectors/products/relational/h2-database/trigger/H2Capture.java"
  server_cp="$work:$jar"
  javac -cp "$server_cp" -d "$work" "$(dirname "$0")/recovery/H2TriggerTest.java"
  java -cp "$server_cp" H2TriggerTest "$work/trigger"
  export RIVOMESH_TEST_TRIGGER_CP="$server_cp"
fi
container=$(docker run -d --rm --tmpfs /var/lib/postgresql/data -e POSTGRES_PASSWORD -p 127.0.0.1::5432 postgres:17.12 -c wal_level=logical)
export RIVOMESH_FIXTURE_PG_PORT=$(docker port "$container" 5432/tcp | cut -d: -f2)
java -Dh2.bindAddress=127.0.0.1 -cp "$server_cp" org.h2.tools.Server -tcp -tcpPort 0 -baseDir "$work" -ifNotExists >"$work/server.log" &
server=$!
for attempt in {1..60}; do
  port=$(sed -nE 's/.*:([0-9]+) .*/\1/p' "$work/server.log")
  if [[ -n "$port" ]] && docker exec "$container" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
  sleep 0.5
done
java -cp "$work:$jar" OutboxProbe H2_DATABASE "jdbc:h2:tcp://127.0.0.1:${port:?}/grid" sa
test -s "$work/journal.mv.db"
python3 "$(dirname "$0")/fixtures/workspace/outbox_task.py" "$jar" "$port" "$container"
