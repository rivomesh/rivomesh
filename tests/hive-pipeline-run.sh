#!/usr/bin/env bash
set -euo pipefail
test_dir="$(cd "$(dirname "$0")" && pwd)"
cd "$test_dir/.."
postgres_metastore=false
distributed_warehouse=false
warehouse_ha=false
tls=false
metastore_failover=false
catalog_failover=false
server2_replacement=false
internal_metastore_tls=false
while [ "$#" -gt 0 ]; do
    case "$1" in
        --tls) tls=true; shift ;;
        --internal-metastore-tls) internal_metastore_tls=true; shift ;;
        --metastore-failover) metastore_failover=true; shift ;;
        --catalog-failover) catalog_failover=true; shift ;;
        --server2-replacement) server2_replacement=true; shift ;;
        *) break ;;
    esac
done
if [ "$#" -ne 0 ]; then
    if [ "$#" -lt 2 ] || [ "$#" -gt 3 ] || [ "$1" != "--postgres-metastore" ]; then
        printf '%s\n' "Usage: $0 [--tls] [--internal-metastore-tls] [--metastore-failover|--catalog-failover|--server2-replacement] [--postgres-metastore /path/to/postgresql-jdbc.jar [--hdfs|--hdfs-ha]]" >&2
        exit 2
    fi
    postgres_metastore=true
    case "${3:-}" in
        --hdfs) distributed_warehouse=true ;;
        --hdfs-ha) distributed_warehouse=true; warehouse_ha=true ;;
        '') ;;
        *) printf '%s\n' "Expected --hdfs or --hdfs-ha" >&2; exit 2 ;;
    esac
    export COMPOSE_DISABLE_ENV_FILE=1
    unset COMPOSE_ENV_FILES
fi
if { "$metastore_failover" || "$catalog_failover" || "$server2_replacement" || "$internal_metastore_tls"; } && ! "$postgres_metastore"; then
    printf '%s\n' "Metastore TLS, catalog and HiveServer2 replacement profiles require --postgres-metastore /path/to/postgresql-jdbc.jar" >&2
    exit 2
fi
if { "$metastore_failover" && "$warehouse_ha"; } ||
   { "$catalog_failover" && { "$metastore_failover" || "$distributed_warehouse"; }; } ||
   { "$server2_replacement" && { "$metastore_failover" || "$catalog_failover" || "$warehouse_ha"; }; }; then
    printf '%s\n' "Choose one HiveServer2, Metastore, catalog or NameNode failover profile" >&2
    exit 2
fi
export RIVOMESH_HIVE_METASTORE_FAILOVER="$metastore_failover"
export RIVOMESH_HIVE_HDFS_HA="$warehouse_ha"
export RIVOMESH_HIVE_CATALOG_FAILOVER="$catalog_failover"
export RIVOMESH_HIVE_SERVER2_REPLACEMENT="$server2_replacement"
export RIVOMESH_HIVE_INTERNAL_METASTORE_TLS="$internal_metastore_tls"
if "$postgres_metastore"; then
    export RIVOMESH_TEST_PROJECT="rivomesh-hive-postgres-$$"
else
    export RIVOMESH_TEST_PROJECT="rivomesh-hive-pipeline-$$"
fi
compose=(docker compose -p "$RIVOMESH_TEST_PROJECT" -f "$test_dir/hive-compose.yml")
marker_dir="$test_dir/../target/broker-tests/$RIVOMESH_TEST_PROJECT/acceptance"
export RIVOMESH_HIVE_DIR="/project/target/broker-tests/$RIVOMESH_TEST_PROJECT/acceptance"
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
private_tls=
paused_warehouse_journal=
cleanup(){
    status=$?
    if [ "$status" -ne 0 ]; then
        "${compose[@]}" logs --no-color --tail 150 > "$marker_dir/containers.log" 2>&1 || true
    fi
    down_status=0
    if [ -n "$paused_warehouse_journal" ]; then
        docker unpause "$paused_warehouse_journal" >/dev/null || down_status=$?
    fi
    "${compose[@]}" down -v --remove-orphans || down_status=$?
    if [ -n "$private_metastore_config" ]; then
        rm -f -- "$private_metastore_config/server2.xml" "$private_metastore_config/metastore.xml" \
            "$private_metastore_config/server.jks" "$private_metastore_config/server.pem" \
            "$private_metastore_config/trust.jks" "$private_metastore_config/metastore-tls.json"
        rmdir -- "$private_metastore_config"
    fi
    if [ -n "$private_tls" ]; then
        for file in server.jks server.pem jssecacerts hive-site.xml tls-compose.json; do
            if [ -f "$private_tls/$file" ]; then rm -- "$private_tls/$file"; fi
        done
        rmdir -- "$private_tls"
    fi
    if [ "$status" -ne 0 ]; then exit "$status"; fi
    exit "$down_status"
}
trap cleanup EXIT
warehouse_uri=file:/opt/hive/data/warehouse
warehouse_path=/user/hive/warehouse
warehouse_active=warehouse-nn
if "$distributed_warehouse"; then warehouse_uri="hdfs://warehouse-nn:9000$warehouse_path"; fi
if "$warehouse_ha"; then warehouse_uri="hdfs://warehouse$warehouse_path"; fi

warehouse_cmd(){
    "${compose[@]}" exec -T "$warehouse_active" /opt/hadoop/bin/hdfs "$@"
}

require_warehouse_nodes(){
    local expected="$1" phase="$2" deadline=$((SECONDS+120))
    while [ "$SECONDS" -lt "$deadline" ]; do
        if warehouse_cmd dfsadmin -report -live > "$marker_dir/hdfs-$phase.txt" 2>&1 &&
            grep -q "Live datanodes ($expected):" "$marker_dir/hdfs-$phase.txt"; then return 0; fi
        sleep 2
    done
    printf '%s\n' "HDFS did not report $expected live DataNodes during $phase" >&2
    return 1
}

require_warehouse_blocks(){
    local expected="$1" phase="$2" deadline=$((SECONDS+120))
    local -a fsck_options=()
    if "$warehouse_ha"; then fsck_options=(-fs "hdfs://$warehouse_active:9000"); fi
    while [ "$SECONDS" -lt "$deadline" ]; do
        if warehouse_cmd fsck "${fsck_options[@]}" "$warehouse_path" -files -blocks -locations > "$marker_dir/hdfs-blocks-$phase.txt" 2>&1 &&
            awk -v expected="$expected" '
                /Live_repl=/ {
                    blocks++
                    if ($0 !~ ("Live_repl=" expected "([^0-9]|$)")) under_replicated = 1
                }
                END { exit (blocks == 0 || under_replicated) }
            ' "$marker_dir/hdfs-blocks-$phase.txt" &&
            grep -q 'Status: HEALTHY' "$marker_dir/hdfs-blocks-$phase.txt"; then return 0; fi
        sleep 2
    done
    printf '%s\n' "HDFS warehouse did not reach $expected live replicas per block during $phase" >&2
    return 1
}

require_namenode_state(){
    local id="$1" expected="$2" deadline=$((SECONDS+120))
    while [ "$SECONDS" -lt "$deadline" ]; do
        if warehouse_cmd haadmin -getServiceState "$id" 2>/dev/null | grep -qx "$expected"; then return; fi
        sleep 2
    done
    printf 'NameNode %s never entered %s\n' "$id" "$expected" >&2
    return 1
}

start_warehouse_ha(){
    compose+=(-f "$test_dir/hive-hdfs-ha-compose.yml")
    "${compose[@]}" up -d --wait --wait-timeout 150 warehouse-jn-1 warehouse-jn-2 warehouse-jn-3
    "${compose[@]}" up -d warehouse-nn
    require_namenode_state nn1 standby
    "${compose[@]}" up -d warehouse-nn-b
    require_namenode_state nn2 standby
    warehouse_cmd haadmin -transitionToActive nn1
    require_namenode_state nn1 active
    "${compose[@]}" up -d warehouse-a warehouse-b
}

require_same_warehouse_blocks(){
    python3 - "$marker_dir/hdfs-blocks-before-nn.txt" "$marker_dir/hdfs-blocks-after-nn.txt" <<'PY'
from pathlib import Path
import re
import sys

def blocks(name):
    return sorted(re.findall(r"BP-[^:\s]+:blk_-?\d+_\d+", Path(name).read_text()))

old, active = map(blocks, sys.argv[1:])
assert old and old == active, "Existing HDFS blocks changed during NameNode promotion"
PY
}

prepare_hive_tls(){
    private_tls=$(mktemp -d "$marker_dir/hive-tls.XXXXXXXX")
    local keytool="${JAVA_HOME:+$JAVA_HOME/bin/}keytool"
    "$keytool" -genkeypair -noprompt -keyalg RSA -keysize 2048 -validity 2 -dname CN=hive -ext SAN=dns:hive \
        -alias hive -storetype JKS -keystore "$private_tls/server.jks" -storepass changeit -keypass changeit
    "$keytool" -exportcert -rfc -alias hive -keystore "$private_tls/server.jks" -storepass changeit -file "$private_tls/server.pem"
    "$keytool" -importcert -noprompt -alias hive-fixture -file "$private_tls/server.pem" -storetype JKS \
        -keystore "$private_tls/jssecacerts" -storepass changeit
    chmod 0644 "$private_tls/server.jks" "$private_tls/jssecacerts"
    python3 - "$1" "$private_tls" <<'TLS'
from pathlib import Path
import json
import sys
from xml.etree import ElementTree as xml

settings = xml.parse(sys.argv[1])
directory = Path(sys.argv[2])
for name, value in (
    ('hive.server2.use.SSL', 'true'),
    ('hive.server2.keystore.path', '/hive-tls/server.jks'),
    ('hive.server2.keystore.password', 'changeit'),
):
    entry = xml.SubElement(settings.getroot(), 'property')
    xml.SubElement(entry, 'name').text = name
    xml.SubElement(entry, 'value').text = value
settings.write(directory/'hive-site.xml', encoding='UTF-8', xml_declaration=True)
url = 'jdbc:hive2://hive:10000/default;auth=noSasl;ssl=true;sslTrustStore=/hive-tls/jssecacerts;trustStorePassword=changeit'
overlay = dict(services={
    'hive': dict(networks={'default': {'aliases': ['hive-wrong-host']}},
                 volumes=[f'{directory}/hive-site.xml:/opt/hive/conf/hive-site.xml:ro',
                          f'{directory}/server.jks:/hive-tls/server.jks:ro',
                          f'{directory}/jssecacerts:/hive-tls/jssecacerts:ro'],
                 healthcheck=dict(test=['CMD', 'beeline', '--silent=true', '-u', url, '-e', 'SELECT 1'])),
    'tests': dict(environment={'RIVOMESH_HIVE_TLS': 'true'},
                  volumes=[f'{directory}/jssecacerts:/opt/java/openjdk/lib/security/jssecacerts:ro']),
})
(directory/'tls-compose.json').write_text(json.dumps(overlay))
TLS
    compose+=(-f "$private_tls/tls-compose.json")
}

if "$postgres_metastore"; then
    source "$test_dir/hive/postgres-metastore.sh"
    prepare_postgres_metastore "$2" "$warehouse_uri"
    if "$internal_metastore_tls"; then prepare_metastore_tls; fi
    if "$metastore_failover"; then compose+=(--profile metastore-failover); fi
    if "$catalog_failover"; then
        source "$test_dir/hive/postgres-catalog-ha.sh"
        compose+=(-f "$test_dir/hive-postgres-catalog-ha-compose.yml")
    fi
    if "$tls"; then prepare_hive_tls "$private_metastore_config/server2.xml"; fi
    if "$distributed_warehouse"; then
        compose+=(-f "$test_dir/hive-hdfs-warehouse-compose.yml")
        if "$warehouse_ha"; then
            start_warehouse_ha
        else
            "${compose[@]}" up -d warehouse-nn warehouse-a warehouse-b
        fi
        require_warehouse_nodes 2 baseline
        warehouse_cmd dfs -mkdir -p "$warehouse_path" /tmp
        warehouse_cmd dfs -chown hive:hive "$warehouse_path"
        warehouse_cmd dfs -chmod 1777 /tmp
        warehouse_cmd version > "$marker_dir/hdfs-version.txt"
    fi
    "${compose[@]}" up -d --wait --wait-timeout 180 metastore-db mysql postgres
    "${compose[@]}" run --rm --no-deps -T metastore-init
    if "$catalog_failover"; then start_catalog_standby; fi
    "${compose[@]}" up -d --wait --wait-timeout 240 metastore
    "${compose[@]}" exec -T metastore /opt/hive/bin/schematool -dbType postgres -validate
    "${compose[@]}" up -d --wait --wait-timeout 480 hive
else
    if "$tls"; then prepare_hive_tls "$test_dir/hive/hive-site.xml"; fi
    "${compose[@]}" run --rm --no-deps -T init
    "${compose[@]}" up -d --wait --wait-timeout 480 hive mysql postgres
fi
"${compose[@]}" run --rm --no-deps -T -e RIVOMESH_TEST_ARTIFACT -e RIVOMESH_HIVE_METASTORE_FAILOVER \
    -e RIVOMESH_HIVE_HDFS_HA -e RIVOMESH_HIVE_CATALOG_FAILOVER -e RIVOMESH_HIVE_SERVER2_REPLACEMENT -e RIVOMESH_HIVE_INTERNAL_METASTORE_TLS \
    tests bash tests/hive-pipeline-in-container.sh &
test_pid=$!
while kill -0 "$test_pid" 2>/dev/null; do
    if "$catalog_failover" && [ -f "$marker_dir/catalog-failover.request" ] && [ ! -f "$marker_dir/catalog-failover.done" ]; then
        promote_catalog_standby
        touch "$marker_dir/catalog-failover.done"
    fi
    if "$warehouse_ha" && [ -f "$marker_dir/hdfs-ha.request" ] && [ ! -f "$marker_dir/hdfs-ha.done" ]; then
        observe_postgres_catalog before hdfs
        require_warehouse_blocks 2 before-nn
        hiveserver_before=$("${compose[@]}" ps -q hive)
        started_before=$(docker inspect --format '{{.State.StartedAt}}' "$hiveserver_before")
        paused_warehouse_journal=$("${compose[@]}" ps -q warehouse-jn-3)
        test -n "$paused_warehouse_journal"
        docker pause "$paused_warehouse_journal" >/dev/null
        test "$(docker inspect --format '{{.State.Paused}}' "$paused_warehouse_journal")" = true
        "${compose[@]}" kill -s SIGKILL warehouse-nn
        test -z "$("${compose[@]}" ps --status running -q warehouse-nn)"
        warehouse_active=warehouse-nn-b
        warehouse_cmd haadmin -transitionToActive --forceactive nn2
        require_namenode_state nn2 active
        require_warehouse_nodes 2 after-nn
        require_warehouse_blocks 2 after-nn
        require_same_warehouse_blocks
        observe_postgres_catalog after hdfs
        cmp "$marker_dir/catalog-before.tsv" "$marker_dir/catalog-after.tsv"
        cmp "$marker_dir/catalog-started-before.txt" "$marker_dir/catalog-started-after.txt"
        test "$("${compose[@]}" ps -q hive)" = "$hiveserver_before"
        test "$(docker inspect --format '{{.State.StartedAt}}' "$hiveserver_before")" = "$started_before"
        printf '%s\n' 'HIVE_HDFS_NAMENODE_PROMOTED: two JournalNodes promote the standby and preserve the original warehouse blocks'
        touch "$marker_dir/hdfs-ha.done"
    fi
    if "$metastore_failover" && [ -f "$marker_dir/metastore-failover.request" ] && [ ! -f "$marker_dir/metastore-failover.done" ]; then
        observe_postgres_catalog before "${warehouse_uri%%:*}"
        hiveserver_before=$("${compose[@]}" ps -q hive)
        started_before=$(docker inspect --format '{{.State.StartedAt}}' "$hiveserver_before")
        "${compose[@]}" up -d --wait --wait-timeout 240 metastore-secondary
        "${compose[@]}" kill -s SIGKILL metastore
        test "$("${compose[@]}" ps -q hive)" = "$hiveserver_before"
        test "$(docker inspect --format '{{.State.StartedAt}}' "$hiveserver_before")" = "$started_before"
        observe_postgres_catalog after "${warehouse_uri%%:*}"
        cmp "$marker_dir/catalog-before.tsv" "$marker_dir/catalog-after.tsv"
        cmp "$marker_dir/catalog-started-before.txt" "$marker_dir/catalog-started-after.txt"
        printf '%s\n' "HIVE_METASTORE_MEMBER_SWITCHED: HiveServer2 and the native PostgreSQL catalog keep the original identities"
        touch "$marker_dir/metastore-failover.done"
    fi
    if [ -f "$marker_dir/stop.request" ] && [ ! -f "$marker_dir/stop.done" ]; then
        if "$server2_replacement"; then
            observe_postgres_catalog before "${warehouse_uri%%:*}"
            replaced_server=$("${compose[@]}" ps -q hive)
            preserved_metastore=$("${compose[@]}" ps -q metastore)
            preserved_metastore_started=$(docker inspect --format '{{.State.StartedAt}}' "$preserved_metastore")
            "${compose[@]}" kill -s SIGKILL hive
            test -z "$("${compose[@]}" ps --status running -q hive)"
            "${compose[@]}" rm -f hive
        elif "$postgres_metastore"; then
            observe_postgres_catalog before "${warehouse_uri%%:*}"
            if "$distributed_warehouse"; then
                require_warehouse_blocks 2 before
                "${compose[@]}" kill -s SIGKILL warehouse-b
                require_warehouse_nodes 1 degraded
                require_warehouse_blocks 1 degraded
            fi
            "${compose[@]}" stop hive metastore
            "${compose[@]}" stop metastore-db
        else
            "${compose[@]}" stop hive
        fi
        touch "$marker_dir/stop.done"
    fi
    if [ -f "$marker_dir/start.request" ] && [ ! -f "$marker_dir/start.done" ]; then
        if "$server2_replacement"; then
            "${compose[@]}" up -d --no-deps --wait --wait-timeout 480 hive
            test "$("${compose[@]}" ps -q hive)" != "$replaced_server"
            test "$("${compose[@]}" ps -q metastore)" = "$preserved_metastore"
            test "$(docker inspect --format '{{.State.StartedAt}}' "$preserved_metastore")" = "$preserved_metastore_started"
            observe_postgres_catalog after "${warehouse_uri%%:*}"
            cmp "$marker_dir/catalog-before.tsv" "$marker_dir/catalog-after.tsv"
            cmp "$marker_dir/catalog-started-before.txt" "$marker_dir/catalog-started-after.txt"
            printf '%s\n' 'HIVE_SERVER2_REPLACED: new HiveServer2 at the original endpoint, preserving the external catalog and Metastore'
        elif "$postgres_metastore"; then
            "${compose[@]}" start --wait --wait-timeout 180 metastore-db
            "${compose[@]}" start --wait --wait-timeout 240 metastore
            observe_postgres_catalog after "${warehouse_uri%%:*}"
            cmp "$marker_dir/catalog-before.tsv" "$marker_dir/catalog-after.tsv"
            if cmp -s "$marker_dir/catalog-started-before.txt" "$marker_dir/catalog-started-after.txt"; then
                printf '%s\n' "PostgreSQL Metastore catalog did not restart" >&2
                exit 1
            fi
            printf '%s\n' "HIVE_POSTGRES_METASTORE_CATALOG_ACCEPTED: PostgreSQL catalog restarted with its original system, table, resource, owner and warehouse location"
        fi
        if ! "$server2_replacement"; then "${compose[@]}" start --wait --wait-timeout 480 hive; fi
        touch "$marker_dir/start.done"
    fi
    sleep 1
done
wait "$test_pid"
if "$warehouse_ha"; then
    require_warehouse_blocks 2 on-two-journals
    docker unpause "$paused_warehouse_journal" >/dev/null
    recovered_journal="$paused_warehouse_journal"
    paused_warehouse_journal=
    # Health failures from the pause can linger until the next successful check.
    deadline=$((SECONDS+150))
    until [ "$(docker inspect --format '{{.State.Health.Status}}' "$recovered_journal")" = healthy ]; do
        if [ "$SECONDS" -ge "$deadline" ]; then
            printf '%s\n' 'Recovered JournalNode did not regain native readiness' >&2
            exit 1
        fi
        sleep 2
    done
    "${compose[@]}" start warehouse-nn
    require_namenode_state nn1 standby
    require_namenode_state nn2 active
    printf '%s\n' 'HIVE_HDFS_HA_RECOVERED: fenced former active returns as standby and all three journal services are online'
elif "$distributed_warehouse" && ! "$metastore_failover" && ! "$server2_replacement"; then
    require_warehouse_blocks 1 after-degraded-catch-up
    "${compose[@]}" start warehouse-b
    require_warehouse_nodes 2 restored
    require_warehouse_blocks 2 restored
    printf '%s\n' "HIVE_HDFS_REPLICA_RECOVERY_ACCEPTED: native warehouse blocks survive one DataNode loss, remain readable during caught-up CDC and return to two copies on original-volume recovery"
fi
final_sha=$(python3 - "$RIVOMESH_TEST_ARTIFACT" <<'PY_SHA'
from hashlib import file_digest
import sys

with open(sys.argv[1], "rb") as artifact:
    print(file_digest(artifact, "sha256").hexdigest())
PY_SHA
)
test "$final_sha" = "${artifact_proof##* }"
printf '%s\n' "$artifact_proof"
