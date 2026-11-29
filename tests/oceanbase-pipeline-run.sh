#!/usr/bin/env bash
set -euo pipefail
test_dir="$(cd "$(dirname "$0")" && pwd)"
export RIVOMESH_TEST_PROJECT="${RIVOMESH_OB_REUSE_PROJECT:-rivomesh-oceanbase-pipeline-$$}"
if [[ ! "$RIVOMESH_TEST_PROJECT" =~ ^rivomesh-oceanbase-(pipeline|dev)-[0-9]+$ ]]; then exit 2; fi
compose=(docker compose -p "$RIVOMESH_TEST_PROJECT" -f "$test_dir/oceanbase-compose.yml")
restart_style=${RIVOMESH_OB_RESTART_STYLE:-obd}
if [[ "$restart_style" != obd && "$restart_style" != container ]]; then exit 2; fi
marker_dir="$test_dir/../target/broker-tests/$RIVOMESH_TEST_PROJECT/acceptance-$$"
export RIVOMESH_OB_DIR="/project/target/broker-tests/$RIVOMESH_TEST_PROJECT/acceptance-$$"
mkdir -p "$marker_dir"
python3 "$test_dir/messaging-prebuilt-check.py"
cleanup(){
    status=$?
    if [ "$status" -ne 0 ]; then
        "${compose[@]}" logs --no-color --tail 150 > "$marker_dir/containers.log" 2>&1 || true
    fi
    "${compose[@]}" down -v --remove-orphans
}
trap cleanup EXIT
"${compose[@]}" up -d --wait --wait-timeout 480 oceanbase mysql postgres
"${compose[@]}" run --rm --no-deps -T tests bash tests/oceanbase-pipeline-in-container.sh &
test_pid=$!
while kill -0 "$test_pid" 2>/dev/null; do
    if [ -f "$marker_dir/stop.request" ] && [ ! -f "$marker_dir/stop.done" ]; then
        if [[ "$restart_style" == obd ]]; then
            "${compose[@]}" exec -T oceanbase obd cluster stop obcluster
        else
            "${compose[@]}" stop oceanbase
        fi
        touch "$marker_dir/stop.done"
    fi
    if [ -f "$marker_dir/start.request" ] && [ ! -f "$marker_dir/start.done" ]; then
        if [[ "$restart_style" == obd ]]; then
            "${compose[@]}" exec -T oceanbase obd cluster start obcluster
            "${compose[@]}" up -d --wait --wait-timeout 480 --no-deps oceanbase
        else
            "${compose[@]}" start --wait --wait-timeout 480 oceanbase
        fi
        touch "$marker_dir/start.done"
    fi
    sleep 1
done
wait "$test_pid"
python3 "$test_dir/verify-artifact.py" "${RIVOMESH_TEST_ARTIFACT:-runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar}"
