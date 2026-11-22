#!/usr/bin/env bash
set -euo pipefail
test_dir="$(cd "$(dirname "$0")" && pwd)"
cd "$test_dir/.."
postgres_metastore=false
if [ "$#" -ne 0 ]; then
    if [ "$#" -ne 2 ] || [ "$1" != "--postgres-metastore" ]; then
        printf '%s\n' "Usage: $0 [--postgres-metastore /path/to/postgresql-jdbc.jar]" >&2
        exit 2
    fi
    postgres_metastore=true
    export COMPOSE_DISABLE_ENV_FILE=1
    unset COMPOSE_ENV_FILES
fi
project="${RIVOMESH_HIVE_REUSE_PROJECT:-rivomesh-hive-native-$$}"
if [[ ! "$project" =~ ^rivomesh-hive-(native|dev)-[0-9]+$ ]]; then exit 2; fi
if "$postgres_metastore" && [ -n "${RIVOMESH_HIVE_REUSE_PROJECT:-}" ]; then
    printf '%s\n' "Use a fresh fixture project for the PostgreSQL Metastore backup test" >&2
    exit 2
fi
compose=(docker compose -p "$project" -f "$test_dir/hive-compose.yml")
marker_dir="$test_dir/../target/broker-tests/$project/native-$$"
export RIVOMESH_HIVE_DIR="/project/target/broker-tests/$project/native-$$"
export RIVOMESH_TEST_ARTIFACT
RIVOMESH_TEST_ARTIFACT=$(python3 - "${RIVOMESH_TEST_ARTIFACT:-sync-app/target/rivomesh-app-0.1.0-SNAPSHOT.jar}" <<'PY'
from pathlib import Path
import sys

print(Path(sys.argv[1]).resolve(strict=True).relative_to(Path.cwd()))
PY
)
mkdir -p "$marker_dir"
artifact_proof=$(python3 "$test_dir/verify-artifact.py" "$RIVOMESH_TEST_ARTIFACT")
printf '%s\n' "$artifact_proof"
private_metastore_config=
cleanup(){
    status=$?
    if [ "$status" -ne 0 ]; then
        if "$postgres_metastore" && [ -n "${RIVOMESH_HIVE_META_PASSWORD:-}" ]; then
            "${compose[@]}" logs --no-color --tail 150 2>&1 |
                sed "s/$RIVOMESH_HIVE_META_PASSWORD/[REDACTED]/g" > "$marker_dir/containers.log" || true
        else
            "${compose[@]}" logs --no-color --tail 150 > "$marker_dir/containers.log" 2>&1 || true
        fi
    fi
    down_status=0
    "${compose[@]}" down -v --remove-orphans || down_status=$?
    if [ -n "$private_metastore_config" ]; then
        rm -f -- "$private_metastore_config/server2.xml" "$private_metastore_config/metastore.xml"
        rmdir -- "$private_metastore_config"
    fi
    if [ "$status" -ne 0 ]; then exit "$status"; fi
    exit "$down_status"
}
trap cleanup EXIT
catalog=/metadata
if "$postgres_metastore"; then
    source "$test_dir/hive/postgres-metastore.sh"
    prepare_postgres_metastore "$2"
    catalog=/catalog
    "${compose[@]}" up -d --wait --wait-timeout 180 metastore-db
    "${compose[@]}" run --rm --no-deps -T metastore-init
    "${compose[@]}" up -d --wait --wait-timeout 240 metastore
    "${compose[@]}" exec -T metastore /opt/hive/bin/schematool -dbType postgres -validate
elif ! "${compose[@]}" ps --status running --services | grep -qx hive; then
    # The database must be closed before opening the embedded Derby catalog.
    "${compose[@]}" run --rm --no-deps -T init
fi
"${compose[@]}" up -d --wait --wait-timeout 480 hive

stop_warehouse(){
    "${compose[@]}" stop hive
    if "$postgres_metastore"; then
        "${compose[@]}" stop metastore
        "${compose[@]}" stop metastore-db
    fi
}
start_warehouse(){
    if "$postgres_metastore"; then
        "${compose[@]}" start --wait --wait-timeout 180 metastore-db
        "${compose[@]}" start --wait --wait-timeout 240 metastore
    fi
    "${compose[@]}" start --wait --wait-timeout 480 hive
}

"${compose[@]}" run --rm --no-deps -T -e RIVOMESH_TEST_ARTIFACT tests bash tests/hive-materializer-in-container.sh &
test_pid=$!
while kill -0 "$test_pid" 2>/dev/null; do
    if [ -f "$marker_dir/restart.request" ] && [ ! -f "$marker_dir/restart.done" ]; then
        stop_warehouse
        "${compose[@]}" run --rm --no-deps -T store \
            "mkdir -p /backup/catalog /backup/warehouse; cp -a $catalog/. /backup/catalog/; cp -a /warehouse/. /backup/warehouse/"
        start_warehouse
        touch "$marker_dir/restart.done"
    fi
    if [ -f "$marker_dir/restore.request" ] && [ ! -f "$marker_dir/restore.done" ]; then
        stop_warehouse
        # Restore only this disposable project's closed catalog and warehouse volumes.
        "${compose[@]}" run --rm --no-deps -T store \
            "find $catalog -mindepth 1 -maxdepth 1 -exec rm -rf -- {} +; find /warehouse -mindepth 1 -maxdepth 1 -exec rm -rf -- {} +; cp -a /backup/catalog/. $catalog/; cp -a /backup/warehouse/. /warehouse/"
        start_warehouse
        touch "$marker_dir/restore.done"
    fi
    sleep 1
done
wait "$test_pid"
final_proof=$(python3 "$test_dir/verify-artifact.py" "$RIVOMESH_TEST_ARTIFACT")
test "$final_proof" = "$artifact_proof"
printf '%s\n' "$final_proof"
